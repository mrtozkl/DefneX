//! Server-side membership for signed sessions and short-lived login counters.
use super::{sql, Client, MetadataConfig, ReplicatorError, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

#[derive(Clone, Serialize)]
pub(crate) struct Session {
    pub id: String,
    pub provider: String,
    pub username: String,
    pub issued_at: i64,
    pub expires_at: i64,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Revoke {
    Session { id: String },
    User { provider: String, username: String },
}

#[derive(Default)]
struct Local {
    sessions: HashMap<String, Session>,
    windows: HashMap<String, (i64, i32)>,
}

#[derive(Default)]
pub(crate) struct Registry {
    db: Option<MetadataConfig>,
    connection: Mutex<Option<Arc<Client>>>,
    local: Mutex<Local>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("managed", &self.db.is_some())
            .finish()
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

impl Registry {
    pub fn new(db: Option<MetadataConfig>) -> Self {
        Self {
            db,
            ..Self::default()
        }
    }

    async fn client(&self) -> Result<Option<Arc<Client>>> {
        let Some(db) = &self.db else { return Ok(None) };
        let mut slot = self.connection.lock().await;
        if let Some(client) = slot.as_ref().filter(|c| !c.is_closed()) {
            return Ok(Some(client.clone()));
        }
        let client = Arc::new(db.connect().await?);
        *slot = Some(client.clone());
        Ok(Some(client))
    }

    pub async fn add(&self, id: String, provider: &str, user: &str, ttl: u64) -> Result<()> {
        let issued_at = now();
        let expires_at = issued_at.saturating_add(ttl as i64);
        if let Some(db) = self.client().await? {
            sql(db.execute(
                "WITH expired AS (DELETE FROM defnex.ui_sessions WHERE expires_at<=now())
                 INSERT INTO defnex.ui_sessions(session_id,provider,username,expires_at)
                 VALUES ($1,$2,$3,to_timestamp($4::bigint))",
                &[&id, &provider, &user, &expires_at],
            ))
            .await?;
        } else {
            let mut local = self.local.lock().await;
            local.sessions.retain(|_, s| s.expires_at > issued_at);
            if local.sessions.len() >= 16384 {
                return Err(ReplicatorError::config("session capacity reached"));
            }
            local.sessions.insert(
                id.clone(),
                Session {
                    id,
                    provider: provider.into(),
                    username: user.into(),
                    issued_at,
                    expires_at,
                },
            );
        }
        Ok(())
    }

    pub async fn active(&self, id: &str) -> Result<bool> {
        if let Some(db) = self.client().await? {
            return Ok(sql(db.query_opt(
                "SELECT 1 FROM defnex.ui_sessions WHERE session_id=$1 AND expires_at>now()",
                &[&id],
            ))
            .await?
            .is_some());
        }
        Ok(self
            .local
            .lock()
            .await
            .sessions
            .get(id)
            .is_some_and(|s| s.expires_at > now()))
    }

    pub async fn list(&self) -> Result<Vec<Session>> {
        if let Some(db) = self.client().await? {
            return Ok(sql(db.query("SELECT session_id,provider,username,
                floor(extract(epoch FROM issued_at))::bigint, floor(extract(epoch FROM expires_at))::bigint
                FROM defnex.ui_sessions WHERE expires_at>now() ORDER BY issued_at DESC,session_id LIMIT 500",&[])).await?
                .into_iter().map(|r| Session{id:r.get(0),provider:r.get(1),username:r.get(2),issued_at:r.get(3),expires_at:r.get(4)}).collect());
        }
        let mut list: Vec<_> = self
            .local
            .lock()
            .await
            .sessions
            .values()
            .filter(|s| s.expires_at > now())
            .cloned()
            .collect();
        list.sort_unstable_by_key(|s| std::cmp::Reverse(s.issued_at));
        list.truncate(500);
        Ok(list)
    }

    pub async fn revoke(&self, which: &Revoke) -> Result<u64> {
        if let Some(db) = self.client().await? {
            return match which {
                Revoke::Session { id } => {
                    sql(db.execute("DELETE FROM defnex.ui_sessions WHERE session_id=$1", &[id]))
                        .await
                }
                Revoke::User { provider, username } => {
                    sql(db.execute(
                        "DELETE FROM defnex.ui_sessions WHERE provider=$1 AND username=$2",
                        &[provider, username],
                    ))
                    .await
                }
            };
        }
        let mut local = self.local.lock().await;
        let n = local.sessions.len();
        local.sessions.retain(|key, s| match which {
            Revoke::Session { id } => key != id,
            Revoke::User { provider, username } => {
                &s.provider != provider || &s.username != username
            }
        });
        Ok((n - local.sessions.len()) as u64)
    }

    /// Reserve an attempt before a potentially expensive password or LDAP check.
    pub async fn admit(&self, bucket: &str, limit: i32) -> Result<bool> {
        if let Some(db) = self.client().await? {
            // Exclude the current key from cleanup. The upsert owns its entire
            // state transition, including the rollover, even across UI replicas.
            let row=sql(db.query_opt(
                "WITH expired AS (DELETE FROM defnex.login_windows WHERE until_at<=now() AND bucket<>$1)
                 INSERT INTO defnex.login_windows AS w(bucket,until_at,attempts)
                 VALUES($1,now()+interval '60 seconds',1)
                 ON CONFLICT(bucket) DO UPDATE SET
                    attempts=CASE WHEN w.until_at<=now() THEN 1 ELSE w.attempts+1 END,
                    until_at=CASE WHEN w.until_at<=now() THEN excluded.until_at ELSE w.until_at END
                 WHERE w.until_at<=now() OR w.attempts<$2 RETURNING 1", &[&bucket,&limit]
            )).await?;
            return Ok(row.is_some());
        }
        let mut local = self.local.lock().await;
        let t = now();
        local.windows.retain(|_, v| v.0 > t);
        if local.windows.len() >= 16384 && !local.windows.contains_key(bucket) {
            return Ok(false);
        }
        let (_, n) = local.windows.entry(bucket.into()).or_insert((t + 60, 0));
        if *n >= limit {
            return Ok(false);
        }
        *n += 1;
        Ok(true)
    }
}
