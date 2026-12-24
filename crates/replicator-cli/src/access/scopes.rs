//! Map immutable pipeline IDs to exact organizational and project boundaries.
//! A scoped assignment narrows existing permissions. It never grants a role.
use super::{Permission, Permissions};
use replicator_core::{ReplicatorError, Result, WorkspaceConfig};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Debug, Clone, Default)]
pub(crate) struct Policy(Option<Arc<BTreeMap<String, Visibility>>>);

#[derive(Clone, Debug, Default)]
pub(crate) enum Visibility {
    #[default]
    All,
    Jobs(Arc<BTreeSet<String>>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    global: BTreeSet<String>,
    pipelines: BTreeMap<String, Location>,
    subjects: BTreeMap<String, Vec<Grant>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Location {
    organization: String,
    project: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    organization: String,
    project: Option<String>,
    pipeline: Option<String>,
}

fn valid(s: &str) -> bool {
    !s.is_empty() && s.trim() == s && !s.chars().any(char::is_control) && !s.contains('*')
}
fn principal(s: &str) -> bool {
    matches!(s.split_once(':'),Some(("oidc"|"local"|"ldap",id)) if valid(id))
}
fn invalid() -> ReplicatorError {
    ReplicatorError::config(
        "invalid DEFNEX_UI_SCOPES, check subjects and organization/project/pipeline assignments",
    )
}

impl Policy {
    pub(super) fn from_env(enabled: bool) -> Result<Self> {
        let Some(raw) = std::env::var_os("DEFNEX_UI_SCOPES") else {
            return Ok(Self::default());
        };
        if !enabled {
            return Err(ReplicatorError::config(
                "DEFNEX_UI_SCOPES requires authentication",
            ));
        }
        Self::parse(raw.to_str().ok_or_else(invalid)?)
    }
    fn parse(raw: &str) -> Result<Self> {
        let config: Config = serde_json::from_str(raw).map_err(|_| invalid())?;
        if config.pipelines.is_empty()
            || config.subjects.is_empty()
            || config
                .pipelines
                .iter()
                .any(|(k, v)| !valid(k) || !valid(&v.organization) || !valid(&v.project))
        {
            return Err(invalid());
        }
        let mut entries = BTreeMap::new();
        for actor in config.global {
            if !principal(&actor) {
                return Err(invalid());
            }
            entries.insert(actor, Visibility::All);
        }
        for (actor, grants) in config.subjects {
            if !principal(&actor) || entries.contains_key(&actor) || grants.is_empty() {
                return Err(invalid());
            }
            let mut ids = BTreeSet::new();
            for g in grants {
                if g.pipeline.is_some() && g.project.is_none() {
                    return Err(invalid());
                }
                let mut matched = false;
                for (id, loc) in &config.pipelines {
                    if g.organization == loc.organization
                        && g.project.as_ref().is_none_or(|p| *p == loc.project)
                        && g.pipeline.as_ref().is_none_or(|j| j == id)
                    {
                        ids.insert(id.clone());
                        matched = true;
                    }
                }
                if !matched {
                    return Err(invalid());
                }
            }
            entries.insert(actor, Visibility::Jobs(Arc::new(ids)));
        }
        Ok(Self(Some(Arc::new(entries))))
    }

    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub fn resolve(&self, provider: &str, user: &str) -> Option<Visibility> {
        match &self.0 {
            None => Some(Visibility::All),
            Some(entries) => entries.get(&format!("{provider}:{user}")).cloned(),
        }
    }
}

impl Visibility {
    pub fn restricted(&self) -> bool {
        matches!(self, Self::Jobs(_))
    }
    pub fn permits(&self, id: &str) -> bool {
        match self {
            Self::All => true,
            Self::Jobs(ids) => ids.contains(id),
        }
    }
    pub fn limit(&self, permissions: &mut Permissions) {
        if self.restricted() {
            use Permission::*;
            permissions.0.retain(|p| {
                matches!(
                    p,
                    ConsoleRead | CheckpointRead | CheckpointReset | JobStart | JobStop
                )
            });
        }
    }

    pub fn filter(&self, ws: &mut WorkspaceConfig) {
        if !self.restricted() {
            return;
        }
        ws.jobs.retain(|j| self.permits(&j.job_id));
        let used: BTreeSet<_> = ws
            .jobs
            .iter()
            .flat_map(|j| [&j.source_db_id, &j.target_db_id])
            .collect();
        ws.databases.retain(|id, _| used.contains(id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn grants_are_exact_and_cannot_elevate() {
        let roles=Policy::parse(r#"{
            "global":["local:ops"],
            "pipelines":{"one":{"organization":"eu","project":"a"},"two":{"organization":"eu","project":"a"},
                         "three":{"organization":"eu","project":"b"},"four":{"organization":"us","project":"a"}},
            "subjects":{"ldap:all":[{"organization":"eu"}],"ldap:project":[{"organization":"eu","project":"a"}],
                        "ldap:single":[{"organization":"eu","project":"a","pipeline":"one"}]}
        }"#).unwrap();
        assert!(roles.resolve("ldap", "ops").is_none());
        assert!(roles.resolve("local", "ops").unwrap().permits("unknown"));
        for (name, count) in [("all", 3), ("project", 2), ("single", 1)] {
            let v = roles.resolve("ldap", name).unwrap();
            for (idx, id) in ["one", "two", "three", "four", "unknown"]
                .iter()
                .enumerate()
            {
                assert_eq!(v.permits(id), idx < count);
            }
            let mut permissions = Permissions::for_role(super::super::Role::Admin);
            v.limit(&mut permissions);
            assert!(!permissions.allows(Permission::WorkspaceSave));
            assert!(!permissions.allows(Permission::SessionManage));
            assert!(permissions.allows(Permission::JobStop));
        }
    }
}
