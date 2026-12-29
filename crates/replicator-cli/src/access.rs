//! Console access policy and operation audit. No request or response bodies are recorded.
pub(crate) mod scopes;
use crate::audit::Recent;
use crate::metadata::{logs::AuditSink, MetadataConfig};
use replicator_core::{ReplicatorError, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::{Arc, Mutex},
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Viewer,
    Operator,
    Admin,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum Permission {
    #[serde(rename = "console.read")]
    ConsoleRead,
    #[serde(rename = "session.manage")]
    SessionManage,
    #[serde(rename = "audit.read")]
    AuditRead,
    #[serde(rename = "retention.manage")]
    RetentionManage,
    #[serde(rename = "retention.purge")]
    RetentionPurge,
    #[serde(rename = "retention.hold")]
    RetentionHold,
    #[serde(rename = "backup.read")]
    BackupRead,
    #[serde(rename = "backup.manage")]
    BackupManage,
    #[serde(rename = "backup.restore")]
    BackupRestore,
    #[serde(rename = "checkpoint.read")]
    CheckpointRead,
    #[serde(rename = "checkpoint.reset")]
    CheckpointReset,
    #[serde(rename = "job.start")]
    JobStart,
    #[serde(rename = "job.stop")]
    JobStop,
    #[serde(rename = "workspace.save")]
    WorkspaceSave,
    #[serde(rename = "workspace.validate")]
    WorkspaceValidate,
    #[serde(rename = "catalog.read")]
    CatalogRead,
    #[serde(rename = "deployment.export")]
    DeploymentExport,
    #[serde(rename = "synthetic.generate")]
    SyntheticGenerate,
    #[serde(rename = "synthetic.write")]
    SyntheticWrite,
    #[serde(rename = "synthetic.start")]
    SyntheticStart,
    #[serde(rename = "synthetic.read")]
    SyntheticRead,
    #[serde(rename = "synthetic.control")]
    SyntheticControl,
    #[serde(rename = "synthetic.provider.read")]
    ProviderRead,
    #[serde(rename = "synthetic.provider.add")]
    ProviderAdd,
    #[serde(rename = "synthetic.provider.test")]
    ProviderTest,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Permissions(BTreeSet<Permission>);

impl Permissions {
    pub fn for_role(role: Role) -> Self {
        use Permission::*;
        let mut set = BTreeSet::from([ConsoleRead, CheckpointRead]);
        if role >= Role::Operator {
            set.extend([JobStart, JobStop]);
        }
        if role == Role::Admin {
            set.extend([
                AuditRead,
                SessionManage,
                RetentionManage,
                RetentionPurge,
                RetentionHold,
                BackupRead,
                BackupManage,
                BackupRestore,
                CheckpointReset,
                WorkspaceSave,
                WorkspaceValidate,
                CatalogRead,
                DeploymentExport,
                SyntheticGenerate,
                SyntheticWrite,
                SyntheticStart,
                SyntheticRead,
                SyntheticControl,
                ProviderRead,
                ProviderAdd,
                ProviderTest,
            ]);
        }
        Self(set)
    }

    #[cfg(test)]
    pub fn anonymous() -> Self {
        Self::default()
    }

    pub fn allows(&self, permission: Permission) -> bool {
        self.0.contains(&permission)
    }

    pub fn label(&self) -> &'static str {
        for (role, label) in [
            (Role::Viewer, "viewer"),
            (Role::Operator, "operator"),
            (Role::Admin, "admin"),
        ] {
            if self == &Self::for_role(role) {
                return label;
            }
        }
        "custom"
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Grant {
    Role(Role),
    Permission(Permission),
}

#[derive(Clone, Debug)]
pub struct GroupPolicy {
    groups: Vec<(String, Permissions)>,
    pub fingerprint: String,
}

impl GroupPolicy {
    pub fn parse(raw: &str, url: &str, template: &str) -> Result<Self> {
        use sha2::{Digest, Sha256};
        let invalid = || {
            ReplicatorError::config("DEFNEX_LDAP_GROUP_PERMISSIONS requires a nonempty JSON map of group DNs to lists of known roles or permissions")
        };
        let entries: BTreeMap<String, Vec<Grant>> =
            serde_json::from_str(raw).map_err(|_| invalid())?;
        if entries.is_empty() {
            return Err(invalid());
        }
        let mut groups = BTreeMap::new();
        for (dn, grants) in entries {
            let key = dn.trim().to_ascii_lowercase();
            if !matches!(key.split_once('='), Some((attr, value)) if !attr.trim().is_empty() && !value.trim().is_empty())
                || grants.is_empty()
                || groups.contains_key(&key)
            {
                return Err(invalid());
            }
            let mut set = BTreeSet::from([Permission::ConsoleRead]);
            for grant in grants {
                match grant {
                    Grant::Role(role) => set.extend(Permissions::for_role(role).0),
                    Grant::Permission(permission) => {
                        set.insert(permission);
                    }
                }
            }
            groups.insert(key, Permissions(set));
        }
        // Invalidate group sessions when the directory or the mapping changes.
        let fingerprint = hex::encode(Sha256::digest(format!("{url}\0{template}\0{raw}")));
        Ok(Self {
            groups: groups.into_iter().collect(),
            fingerprint,
        })
    }

    // The signed session carries only indices into this policy's sorted DN list.
    pub fn matched<'a>(&self, memberships: impl Iterator<Item = &'a String>) -> BTreeSet<usize> {
        memberships
            .filter_map(|dn| {
                let key = dn.trim().to_ascii_lowercase();
                self.groups
                    .binary_search_by(|(name, _)| name.cmp(&key))
                    .ok()
            })
            .collect()
    }

    pub fn resolve(&self, matched: &BTreeSet<usize>) -> Option<Permissions> {
        let mut permissions = Permissions::default();
        for &index in matched {
            let (_, grants) = self.groups.get(index)?;
            permissions.0.extend(&grants.0);
        }
        (!permissions.0.is_empty()).then_some(permissions)
    }

    pub fn granting_groups(&self, matched: &BTreeSet<usize>, permission: Permission) -> Vec<&str> {
        matched
            .iter()
            .filter_map(|&index| {
                let (name, grants) = self.groups.get(index)?;
                grants.allows(permission).then_some(name.as_str())
            })
            .collect()
    }
}

#[derive(Clone, Debug, Default)]
pub struct Access {
    pub scopes: scopes::Policy,
    roles: BTreeMap<String, Role>,
    pub groups: Option<GroupPolicy>,
    audit: Option<Arc<Mutex<Journal>>>,
    metadata: Option<Arc<AuditSink>>,
    pub recent: Recent,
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
    pub fn from_env(enabled: bool, url: Option<&str>, template: Option<&str>) -> Result<Self> {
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
        let groups = match std::env::var("DEFNEX_LDAP_GROUP_PERMISSIONS") {
            Ok(raw) => {
                let (Some(url), Some(template)) = (url, template) else {
                    return Err(ReplicatorError::config(
                        "LDAP group permissions require an LDAP URL and bind DN template",
                    ));
                };
                if !enabled
                    || url.trim().is_empty()
                    || !template.contains("{username}")
                    || !template.contains('=')
                {
                    return Err(ReplicatorError::config("LDAP group permissions require authentication and a user DN template containing {username}"));
                }
                Some(GroupPolicy::parse(&raw, url, template)?)
            }
            Err(std::env::VarError::NotPresent) => None,
            Err(_) => {
                return Err(ReplicatorError::config(
                    "invalid DEFNEX_LDAP_GROUP_PERMISSIONS",
                ))
            }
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
        Ok(Self {
            scopes: scopes::Policy::from_env(enabled)?,
            roles,
            groups,
            audit,
            metadata: None,
            recent: Recent::default(),
        })
    }

    fn parse(raw: &str) -> Result<BTreeMap<String, Role>> {
        let roles: BTreeMap<String, Role> = serde_json::from_str(raw).map_err(|_| {
            ReplicatorError::config(
                "expected DEFNEX_UI_ROLES JSON with viewer, operator or admin values",
            )
        })?;
        if roles.keys().any(|s|!matches!(s.split_once(':'),Some(("local"|"ldap"|"oidc", user)) if !user.is_empty() && user.trim()==user)) {
            return Err(ReplicatorError::config("role keys must be local:name, ldap:name or oidc:subject"));
        }
        Ok(roles)
    }

    #[cfg(test)]
    pub fn test_roles(raw: &str) -> Self {
        Self {
            roles: Self::parse(raw).unwrap(),
            ..Default::default()
        }
    }

    pub fn has_roles(&self) -> bool {
        !self.roles.is_empty() || self.groups.is_some()
    }

    pub fn has_oidc_roles(&self) -> bool {
        self.roles.keys().any(|key| key.starts_with("oidc:"))
    }

    pub fn oidc_role(&self, user: &str) -> Option<Role> {
        self.roles.get(&format!("oidc:{user}")).copied()
    }

    pub fn grants(&self, provider: &str, user: &str) -> Permissions {
        self.roles
            .get(&format!("{provider}:{user}"))
            .copied()
            .map(Permissions::for_role)
            .unwrap_or_default()
    }

    pub(crate) fn set_metadata(&mut self, cfg: MetadataConfig) {
        self.metadata = Some(Arc::new(AuditSink::new(cfg)));
    }

    pub async fn record(&self, line: String) {
        self.recent.push(&line);
        self.record_local(&line).await;
        if let Some(sink) = &self.metadata {
            sink.append(&line).await;
        }
    }

    async fn record_local(&self, line: &str) {
        if let Some(sink) = self.audit.clone() {
            let copy = line.to_owned();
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

pub fn policy(method: &str, route: &str) -> Option<Permission> {
    use Permission::*;
    Some(match (method, route) {
        (
            "GET" | "HEAD",
            "/"
            | "/api/auth/session"
            | "/api/status"
            | "/api/workspace"
            | "/api/jobs/{id}/history"
            | "/api/workers"
            | "/metrics",
        ) => ConsoleRead,
        ("POST", "/api/auth/logout") => ConsoleRead,
        ("GET" | "HEAD", "/api/auth/sessions") | ("POST", "/api/auth/sessions/revoke") => {
            SessionManage
        }
        ("GET" | "HEAD", "/api/audit" | "/api/logs" | "/api/retention") => AuditRead,
        ("GET" | "HEAD", "/api/backups") => BackupRead,
        ("POST", "/api/backups/run" | "/api/backups/verify") => BackupManage,
        ("POST", "/api/backups/restore") => BackupRestore,
        ("PUT", "/api/retention/cleanup")
        | ("POST", "/api/retention/cleanup/preview" | "/api/retention/cleanup/run") => {
            RetentionPurge
        }
        ("POST", "/api/retention/holds" | "/api/retention/holds/release") => RetentionHold,
        ("PUT", "/api/retention")
        | ("POST", "/api/retention/preview" | "/api/retention/archive" | "/api/retention/export") => {
            RetentionManage
        }
        ("GET" | "HEAD", "/api/workspace/versions") | ("POST", "/api/workspace/rollback") => {
            WorkspaceSave
        }
        ("GET" | "HEAD", JOB_CHECKPOINT) => CheckpointRead,
        ("GET" | "HEAD" | "PUT", "/api/schedules") | ("POST", "/api/schema/compare") => {
            WorkspaceSave
        }
        ("POST", "/api/catalog") => CatalogRead,
        ("POST", "/api/validate") => WorkspaceValidate,
        ("POST", "/api/synthetic") => SyntheticGenerate,
        ("POST", "/api/synthetic/jobs") => SyntheticStart,
        ("POST", "/api/synthetic/jobs/{id}/{action}") => SyntheticControl,
        ("GET" | "HEAD", "/api/synthetic/jobs" | "/api/synthetic/jobs/{id}") => SyntheticRead,
        ("POST", "/api/synthetic/providers") => ProviderAdd,
        ("POST", "/api/synthetic/providers/test") => ProviderTest,
        ("GET" | "HEAD", "/api/synthetic/providers") => ProviderRead,
        ("POST", JOB_START) => JobStart,
        ("POST", JOB_STOP) => JobStop,
        ("POST", JOB_RESET) => CheckpointReset,
        ("PUT", "/api/workspace") => WorkspaceSave,
        ("GET" | "HEAD", "/api/export/k8s") => DeploymentExport,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roles_are_provider_scoped_and_permissions_are_ordered() {
        let mut access = Access::default();
        assert!(!access.grants("local", "m").allows(Permission::ConsoleRead));
        assert!(!Access::test_roles("{}")
            .grants("local", "m")
            .allows(Permission::ConsoleRead));
        assert!(!access.grants("ldap", "m").allows(Permission::ConsoleRead));
        access.roles = Access::parse(r#"{"local:m":"viewer","ldap:m":"operator"}"#).unwrap();
        assert_eq!(
            access.grants("local", "m"),
            Permissions::for_role(Role::Viewer)
        );
        assert!(!access
            .grants("local", "unknown")
            .allows(Permission::ConsoleRead));
        assert_eq!(
            access.grants("ldap", "m"),
            Permissions::for_role(Role::Operator)
        );
        assert!(Access::parse(r#"{"m":"admin"}"#).is_err());
        assert!(Access::parse(r#"{"local:m":"unknown"}"#).is_err());
        for (method, route, level) in [
            ("GET", "/api/status", Role::Viewer),
            ("GET", "/api/audit", Role::Admin),
            ("GET", "/api/logs", Role::Admin),
            ("GET", "/api/retention", Role::Admin),
            ("GET", "/api/backups", Role::Admin),
            ("POST", "/api/backups/run", Role::Admin),
            ("POST", "/api/backups/verify", Role::Admin),
            ("POST", "/api/backups/restore", Role::Admin),
            ("PUT", "/api/retention", Role::Admin),
            ("POST", "/api/retention/preview", Role::Admin),
            ("POST", "/api/retention/archive", Role::Admin),
            ("POST", "/api/retention/export", Role::Admin),
            ("PUT", "/api/retention/cleanup", Role::Admin),
            ("POST", "/api/retention/cleanup/preview", Role::Admin),
            ("POST", "/api/retention/cleanup/run", Role::Admin),
            ("POST", "/api/retention/holds", Role::Admin),
            ("POST", "/api/retention/holds/release", Role::Admin),
            ("GET", "/api/jobs/{id}/history", Role::Viewer),
            ("GET", "/api/schedules", Role::Admin),
            ("PUT", "/api/schedules", Role::Admin),
            ("POST", "/api/schema/compare", Role::Admin),
            ("GET", "/api/workspace/versions", Role::Admin),
            ("POST", "/api/workspace/rollback", Role::Admin),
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
        ] {
            let permission = policy(method, route).unwrap();
            for role in [Role::Viewer, Role::Operator, Role::Admin] {
                assert_eq!(
                    Permissions::for_role(role).allows(permission),
                    role >= level
                );
            }
        }
        assert!(policy("POST", "/api/future").is_none());
        assert!(!Permissions::anonymous().allows(Permission::RetentionManage));
        assert!(!Permissions::anonymous().allows(Permission::RetentionPurge));
        assert!(!Permissions::anonymous().allows(Permission::RetentionHold));
        assert!(!Permissions::anonymous().allows(Permission::BackupRead));
        assert!(!Permissions::anonymous().allows(Permission::BackupManage));
        assert!(!Permissions::anonymous().allows(Permission::BackupRestore));
    }

    #[test]
    fn directory_memberships_combine_by_full_dn_and_require_a_match() {
        let parse = |raw| GroupPolicy::parse(raw, "ldap://test", "uid={username},dc=test");
        for invalid in [
            r#"{}"#,
            r#"{"cn=ops":[]}"#,
            r#"{"cn=ops":["job.*"]}"#,
            r#"{"":["admin"]}"#,
            r#"{"cn=ops":["admin"],"CN=Ops":["viewer"]}"#,
        ] {
            assert!(parse(invalid).is_err());
        }
        let groups = parse(
            r#"{"CN=Ops,DC=test":["job.start"],"cn=qa,dc=test":["viewer","workspace.validate"]}"#,
        )
        .unwrap();
        let members = [
            "cn=ops,dc=other".into(),
            "cn=ops,dc=test".into(),
            "CN=QA,DC=test".into(),
        ];
        assert!(groups
            .resolve(&groups.matched(members[..1].iter()))
            .is_none());
        let matched = groups.matched(members.iter());
        let rights = groups.resolve(&matched).unwrap();
        assert_eq!(
            groups.granting_groups(&matched, Permission::JobStart),
            ["cn=ops,dc=test"]
        );
        assert!(groups
            .granting_groups(&matched, Permission::JobStop)
            .is_empty());
        assert_eq!(rights.label(), "custom");
        for permission in [
            Permission::JobStart,
            Permission::WorkspaceValidate,
            Permission::CheckpointRead,
        ] {
            assert!(rights.allows(permission));
        }
        for permission in [
            Permission::JobStop,
            Permission::WorkspaceSave,
            Permission::CheckpointReset,
        ] {
            assert!(!rights.allows(permission));
        }
    }

    #[tokio::test]
    async fn audit_rotates_and_preserves_outcomes() {
        let path = std::env::temp_dir().join(format!("defnex_audit_{}.jsonl", std::process::id()));
        let access = Access {
            audit: Some(Arc::new(Mutex::new(Journal {
                path: path.clone(),
                limit: 1,
            }))),
            ..Access::default()
        };
        for outcome in ["denied", "success"] {
            access
                .record(serde_json::json!({"outcome":outcome}).to_string())
                .await;
        }
        for (file, outcome) in [
            (path.clone(), "success"),
            (path.with_extension("jsonl.1"), "denied"),
        ] {
            let item: serde_json::Value =
                serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
            assert_eq!(item["outcome"], outcome);
            fs::remove_file(file).unwrap();
        }
    }
}
