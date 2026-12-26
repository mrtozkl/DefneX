//! Only server-selected identifiers and field names enter an audit event.
//! Never serialize request bodies, response bodies, error messages or configuration values.
use crate::access::{GroupPolicy, Permission};
use crate::auth::Identity;
use axum::http::StatusCode;
use chrono::{SecondsFormat, Utc};
use replicator_core::WorkspaceConfig;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

pub(crate) const MAX_EVENTS: usize = 500;
pub(crate) const MAX_BYTES: usize = 2 * 1024 * 1024;

// Only expose events created by this process. Never serve arbitrary file contents.
#[derive(Debug, Default, Clone)]
pub struct Recent(Arc<Mutex<Buffer>>);

#[derive(Debug, Default)]
struct Buffer {
    lines: VecDeque<String>,
    bytes: usize,
}

impl Recent {
    pub fn push(&self, line: &str) {
        if line.len() > MAX_BYTES {
            return;
        }
        let mut buffer = self.0.lock().unwrap_or_else(|e| e.into_inner());
        while buffer.lines.len() >= MAX_EVENTS || buffer.bytes + line.len() > MAX_BYTES {
            if let Some(old) = buffer.lines.pop_back() {
                buffer.bytes -= old.len();
            }
        }
        buffer.lines.push_front(line.to_owned());
        buffer.bytes += line.len();
    }

    pub fn snapshot(&self) -> String {
        let buffer = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let mut output = String::with_capacity(buffer.bytes + buffer.lines.len() + 2);
        output.push('[');
        for (i, line) in buffer.lines.iter().enumerate() {
            if i > 0 {
                output.push(',');
            }
            output.push_str(line);
        }
        output.push(']');
        output
    }
}

#[derive(Default, Clone)]
pub struct Context(Arc<Mutex<Details>>);

#[derive(Default)]
struct Details {
    actor: Option<String>,
    target: BTreeMap<&'static str, String>,
    additional: BTreeSet<Permission>,
    changes: Vec<Change>,
    resources: BTreeMap<&'static str, Vec<String>>,
}

impl Context {
    pub(crate) fn set_actor(&self, identity: &Identity) {
        self.0.lock().unwrap().actor = Some(format!("{}:{}", identity.provider, identity.user));
    }

    pub(crate) fn actor(&self) -> String {
        self.0
            .lock()
            .unwrap()
            .actor
            .clone()
            .unwrap_or_else(|| "none:anonymous".into())
    }

    pub fn target(&self, key: &'static str, value: &str) {
        let name: String = value
            .chars()
            .take(200)
            .filter(|c| !c.is_control())
            .collect();
        self.0.lock().unwrap().target.insert(key, name);
    }

    pub fn require(&self, permission: Permission) {
        self.0.lock().unwrap().additional.insert(permission);
    }

    pub fn workspace_read(&self, ws: &WorkspaceConfig) {
        let mut details = self.0.lock().unwrap();
        details
            .resources
            .insert("connections", ws.databases.keys().cloned().collect());
        details.resources.insert(
            "pipelines",
            ws.jobs.iter().map(|job| job.job_id.clone()).collect(),
        );
    }

    pub fn saved(&self, old: &WorkspaceConfig, new: &WorkspaceConfig) {
        self.0.lock().unwrap().changes = changes(old, new);
    }
}

pub struct Event<'a> {
    pub method: &'a str,
    pub route: &'a str,
    pub identity: Option<&'a Identity>,
    pub required: Option<Permission>,
    pub status: StatusCode,
}

impl Event<'_> {
    pub fn line(&self, context: &Context, policy: Option<&GroupPolicy>) -> String {
        let now = Utc::now();
        let details = context.0.lock().unwrap();
        let outcome = match self.status {
            StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED | StatusCode::TOO_MANY_REQUESTS => {
                "denied"
            }
            StatusCode::SEE_OTHER if self.route.starts_with("/api/auth/oidc/") => "success",
            s if s.is_success() => "success",
            _ => "failed",
        };
        let action = match self.route {
            "/api/auth/login" | "/api/auth/oidc/callback" => json!("auth.login"),
            "/api/auth/oidc/start" => json!("auth.oidc.start"),
            "/api/auth/logout" => json!("auth.logout"),
            "/api/auth/sessions" => json!("auth.sessions"),
            "/api/auth/sessions/revoke" => json!("auth.revoke"),
            "/api/auth/session" => json!("auth.session"),
            "/metrics" => json!("metrics.read"),
            "/api/workspace" if self.required == Some(Permission::ConsoleRead) => {
                json!("workspace.read")
            }
            "/api/status" => json!("status.read"),
            "/api/jobs/{id}/history" => json!("job.history"),
            "/api/logs" => json!("logs.read"),
            "/api/schedules" if self.method == "PUT" => json!("schedule.save"),
            "/api/schedules" => json!("schedule.read"),
            "/api/schema/compare" => json!("schema.compare"),
            "/api/retention" if self.required == Some(Permission::AuditRead) => {
                json!("retention.read")
            }
            "/api/retention" => json!("retention.save"),
            "/api/retention/preview" => json!("retention.preview"),
            "/api/retention/archive" => json!("retention.archive"),
            "/api/retention/export" => json!("retention.export"),
            "/api/backups" => json!("backup.read"),
            "/api/backups/run" => json!("backup.run"),
            "/api/backups/verify" => json!("backup.verify"),
            "/api/backups/restore" => json!("backup.restore"),
            "/api/retention/cleanup" => json!("retention.cleanup.save"),
            "/api/retention/cleanup/preview" => json!("retention.cleanup.preview"),
            "/api/retention/cleanup/run" => json!("retention.cleanup.run"),
            "/api/retention/holds" => json!("retention.hold"),
            "/api/retention/holds/release" => json!("retention.release"),
            "/api/workers" => json!("workers.read"),
            "/api/workspace/versions" => json!("workspace.versions"),
            "/api/workspace/rollback" => json!("workspace.rollback"),
            "/api/synthetic/jobs" if self.required == Some(Permission::SyntheticRead) => {
                json!("synthetic.list")
            }
            _ => self
                .required
                .map_or(json!("request.unmapped"), |p| json!(p)),
        };
        let authorization: Vec<_> = self
            .required
            .into_iter()
            .chain(details.additional.iter().copied())
            .map(|permission| {
                let granted = self
                    .identity
                    .is_some_and(|i| i.permissions.allows(permission));
                let groups = match (policy, self.identity) {
                    (Some(policy), Some(user)) => policy.granting_groups(&user.groups, permission),
                    _ => vec![],
                };
                json!({"permission":permission, "granted":granted, "groups":groups})
            })
            .collect();
        json!({
            "type":"defnex.audit",
            "timestamp_ms":now.timestamp_millis(),
            "timestamp":now.to_rfc3339_opts(SecondsFormat::Millis, true),
            "actor":self.identity.map(|i| i.user.as_str()),
            "provider":self.identity.map(|i| i.provider.as_str()),
            "role":self.identity.map(Identity::role),
            "action":action, "permission":self.required, "authorization":authorization,
            "method":self.method, "route":self.route,
            "job_id":details.target.get("job_id"), "target":details.target,
            "resources":details.resources, "changes":details.changes, "status":self.status.as_u16(), "outcome":outcome
        })
        .to_string()
    }
}

#[derive(Serialize)]
struct Change {
    resource: &'static str,
    id: String,
    operation: &'static str,
    fields: Vec<String>,
}

// Compare typed settings only. Map keys inside user data and values (including
// credentials) must never be copied into the log. Treat arrays as one field.
fn changed_fields(before: &Value, after: &Value, prefix: &str, fields: &mut Vec<String>) {
    if before == after {
        return;
    }
    if let (Some(a), Some(b)) = (before.as_object(), after.as_object()) {
        for key in a.keys().chain(b.keys()).collect::<BTreeSet<_>>() {
            let path = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            changed_fields(&before[key], &after[key], &path, fields);
        }
    } else {
        fields.push(prefix.to_owned());
    }
}

fn changes(old: &WorkspaceConfig, new: &WorkspaceConfig) -> Vec<Change> {
    fn compare<T: Serialize>(
        resource: &'static str,
        old: BTreeMap<&str, &T>,
        new: BTreeMap<&str, &T>,
        out: &mut Vec<Change>,
    ) {
        for id in old
            .keys()
            .chain(new.keys())
            .copied()
            .collect::<BTreeSet<_>>()
        {
            let mut fields = Vec::new();
            let operation = match (old.get(id), new.get(id)) {
                (Some(a), Some(b)) => {
                    changed_fields(&json!(a), &json!(b), "", &mut fields);
                    if fields.is_empty() {
                        continue;
                    }
                    "updated"
                }
                (None, Some(_)) => "created",
                (Some(_), None) => "deleted",
                _ => unreachable!(),
            };
            out.push(Change {
                resource,
                id: id.to_owned(),
                operation,
                fields,
            });
        }
    }
    fn databases(ws: &WorkspaceConfig) -> BTreeMap<&str, &replicator_core::DatabaseDefinition> {
        ws.databases
            .iter()
            .map(|(id, db)| (id.as_str(), db))
            .collect()
    }
    fn jobs(ws: &WorkspaceConfig) -> BTreeMap<&str, &replicator_core::JobDefinition> {
        ws.jobs.iter().map(|j| (j.job_id.as_str(), j)).collect()
    }
    let mut out = Vec::new();
    compare("connection", databases(old), databases(new), &mut out);
    compare("pipeline", jobs(old), jobs(new), &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::{Permissions, Role};

    #[test]
    fn changes_track_identifiers_and_field_names_without_values() {
        let old = WorkspaceConfig::from_toml_str_unresolved(include_str!(
            "../tests/fixtures/workspace-c60018a.toml"
        ))
        .unwrap();
        let mut new = old.masked();
        new.merge_masked_secrets(&old);
        assert!(changes(&old, &new).is_empty());
        new.jobs[0].engine.batch_size += 1;
        new.jobs[0].mappings[0].source_name = "private_table".into();
        new.databases.get_mut("a").unwrap().password = Some("private_password".into());
        let moved = new.databases.remove("b").unwrap();
        new.databases.insert("c".into(), moved);
        let context = Context::default();
        context.saved(&old, &new);
        let identity = Identity {
            user: "operator".into(),
            provider: "local".into(),
            groups: BTreeSet::new(),
            permissions: Permissions::for_role(Role::Admin),
        };
        assert_eq!(context.actor(), "none:anonymous");
        context.set_actor(&identity);
        context.target("attempted_user", "impersonator");
        assert_eq!(context.actor(), "local:operator");
        let line = Event {
            method: "PUT",
            route: "/api/workspace",
            identity: Some(&identity),
            required: Some(Permission::WorkspaceSave),
            status: StatusCode::OK,
        }
        .line(&context, None);
        assert!(!line.contains("private_") && !line.contains("DEFNEX_DB_"));
        let event: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(
            event["changes"],
            json!([
                {"resource":"connection","id":"a","operation":"updated","fields":["password"]},
                {"resource":"connection","id":"b","operation":"deleted","fields":[]},
                {"resource":"connection","id":"c","operation":"created","fields":[]},
                {"resource":"pipeline","id":"orders","operation":"updated","fields":["engine.batch_size","mappings"]}
            ])
        );
        assert_eq!(event["actor"], "operator");
        assert_eq!(event["role"], "admin");
        assert_eq!(event["outcome"], "success");
        assert_eq!(event["authorization"][0]["granted"], true);
        assert_eq!(
            chrono::DateTime::parse_from_rfc3339(event["timestamp"].as_str().unwrap())
                .unwrap()
                .timestamp_millis(),
            event["timestamp_ms"].as_i64().unwrap()
        );
    }

    #[test]
    fn recent_events_are_bounded_and_newest_first() {
        let recent = Recent::default();
        for n in 0..=MAX_EVENTS {
            recent.push(&n.to_string());
        }
        let items: Vec<usize> = serde_json::from_str(&recent.snapshot()).unwrap();
        assert_eq!(items.len(), MAX_EVENTS);
        assert_eq!(items[0], MAX_EVENTS);
        assert_eq!(items[MAX_EVENTS - 1], 1);
        let big = json!("x".repeat(MAX_BYTES - 2)).to_string();
        recent.push(&big);
        recent.push("42");
        assert_eq!(recent.snapshot(), "[42]");
    }

    #[test]
    fn denied_check_does_not_attribute_an_unrelated_group() {
        let policy = GroupPolicy::parse(
            r#"{"cn=qa":["synthetic.generate"]}"#,
            "ldap://test",
            "uid={username},dc=test",
        )
        .unwrap();
        let groups = policy.matched(["cn=qa".into()].iter());
        let identity = Identity {
            user: "ada".into(),
            provider: "ldap".into(),
            permissions: policy.resolve(&groups).unwrap(),
            groups,
        };
        let context = Context::default();
        context.require(Permission::SyntheticWrite);
        let line = Event {
            method: "POST",
            route: "/api/synthetic",
            identity: Some(&identity),
            required: Some(Permission::SyntheticGenerate),
            status: StatusCode::FORBIDDEN,
        }
        .line(&context, Some(&policy));
        let event: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(event["outcome"], "denied");
        assert_eq!(
            event["authorization"],
            json!([
                {"permission":"synthetic.generate","granted":true,"groups":["cn=qa"]},
                {"permission":"synthetic.write","granted":false,"groups":[]}
            ])
        );
        assert!(!Permissions::anonymous().allows(Permission::AuditRead));
    }
}
