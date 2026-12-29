use crate::access::{policy, scopes::Visibility, Access, Permissions};
use crate::audit::{Context, Event};
use axum::{
    extract::{MatchedPath, Path},
    RequestExt,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use hmac::{Hmac, KeyInit, Mac};
use ldap3::{dn_escape, LdapConnAsync, Scope, SearchEntry};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

pub(crate) mod network;
pub(crate) mod oidc;
pub(crate) mod sessions;
use crate::metadata::security::{Registry, Revoke};
use sessions::{digest, limited, unavailable};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone)]
pub struct AuthConfig {
    pub oidc: Option<Arc<oidc::Provider>>,
    pub registry: Arc<Registry>,
    pub network: network::Network,
    pub access: Access,
    pub enabled: bool,
    pub local_user: Option<String>,
    pub local_password: Option<String>,
    pub ldap_url: Option<String>,
    pub ldap_bind_dn_template: Option<String>,
    pub session_secret: Vec<u8>,
    pub session_ttl_secs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Identity {
    pub user: String,
    pub provider: String,
    pub permissions: Permissions,
    pub groups: BTreeSet<usize>,
}

impl Identity {
    pub fn role(&self) -> &'static str {
        self.permissions.label()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum LoginError {
    Invalid,
    NoGroup,
    Directory,
}

impl From<ldap3::LdapError> for LoginError {
    fn from(_: ldap3::LdapError) -> Self {
        Self::Directory
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl AuthConfig {
    pub(crate) fn require_login(&self) -> replicator_core::Result<()> {
        let present =
            |value: &Option<String>| value.as_deref().is_some_and(|s| !s.trim().is_empty());
        let local = present(&self.local_user) && present(&self.local_password);
        let ldap = present(&self.ldap_url)
            && self
                .ldap_bind_dn_template
                .as_deref()
                .is_some_and(|s| s.contains("{username}"));
        if !self.enabled || !(local || ldap || self.oidc.is_some()) {
            return Err(replicator_core::ReplicatorError::config(
                "The console requires UI authentication. Configure DEFNEX_UI_PASSWORD, LDAP or OIDC.",
            ));
        }
        if !self.access.has_roles() {
            return Err(replicator_core::ReplicatorError::config(
                "Console authorization requires DEFNEX_UI_ROLES or DEFNEX_LDAP_GROUP_PERMISSIONS",
            ));
        }
        Ok(())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            oidc: None,
            registry: Arc::default(),
            network: network::Network::default(),
            access: Access::default(),
            local_user: None,
            local_password: None,
            ldap_url: None,
            ldap_bind_dn_template: None,
            session_secret: b"defnex-dev-session-secret".to_vec(),
            session_ttl_secs: 86_400,
        }
    }

    pub fn verify_local(&self, username: &str, password: &str) -> bool {
        let (Some(expected_user), Some(expected_pw)) =
            (self.local_user.as_deref(), self.local_password.as_deref())
        else {
            return false;
        };
        if username != expected_user
            || username.trim().is_empty()
            || password.trim().is_empty()
            || expected_pw.trim().is_empty()
        {
            return false;
        }
        if let Some(hex_hash) = expected_pw.strip_prefix("sha256:") {
            let actual = hex::encode(Sha256::digest(password.as_bytes()));
            constant_time_eq(actual.as_bytes(), hex_hash.trim().as_bytes())
        } else {
            constant_time_eq(password.as_bytes(), expected_pw.as_bytes())
        }
    }

    fn identity(&self, user: &str, provider: &str) -> Identity {
        Identity {
            user: user.into(),
            provider: provider.into(),
            permissions: self.access.grants(provider, user),
            groups: BTreeSet::new(),
        }
    }

    async fn verify_ldap(&self, user: &str, password: &str) -> Result<Identity, LoginError> {
        let url = self
            .ldap_url
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or(LoginError::Directory)?;
        let template = self
            .ldap_bind_dn_template
            .as_deref()
            .filter(|s| s.contains("{username}"))
            .ok_or(LoginError::Directory)?;
        if user.trim().is_empty() || password.trim().is_empty() {
            return Err(LoginError::Invalid);
        }
        let url = if url.contains("://") {
            url.to_owned()
        } else {
            format!("ldap://{url}")
        };
        let dn = template.replace("{username}", &dn_escape(user.trim()));
        let (conn, mut ldap) = LdapConnAsync::new(&url).await?;
        ldap3::drive!(conn);
        match ldap.simple_bind(&dn, password).await?.rc {
            0 => (),
            49 => return Err(LoginError::Invalid),
            _ => return Err(LoginError::Directory),
        }
        let Some(groups) = &self.access.groups else {
            return Ok(self.identity(user, "ldap"));
        };
        // Read only the bound entry, on the same authenticated connection.
        let (entries, _) = ldap
            .search(&dn, Scope::Base, "(objectClass=*)", vec!["memberOf"])
            .await?
            .success()?;
        let [entry] = entries.try_into().map_err(|_| LoginError::Directory)?;
        let entry = SearchEntry::construct(entry);
        let memberships = entry
            .attrs
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case("memberOf"))
            .flat_map(|(_, values)| values);
        let matched = groups.matched(memberships);
        let permissions = groups.resolve(&matched).ok_or(LoginError::NoGroup)?;
        Ok(Identity {
            user: user.trim().into(),
            provider: "ldap".into(),
            permissions,
            groups: matched,
        })
    }

    fn issue_token(&self, identity: &Identity) -> Option<(String, u64)> {
        let ttl = if identity.provider == "ldap" && self.access.groups.is_some() {
            self.session_ttl_secs.min(900)
        } else {
            self.session_ttl_secs
        };
        let exp = now_secs().saturating_add(ttl);
        let payload = match (&self.access.groups, identity.provider.as_str()) {
            (Some(groups), "ldap") => {
                let data = serde_json::to_vec(&(
                    &identity.user,
                    exp,
                    &groups.fingerprint,
                    &identity.groups,
                ))
                .expect("serializable LDAP claims");
                format!("g2.{}", hex::encode(data))
            }
            _ => format!(
                "{}|{}|{exp}",
                hex::encode(&identity.user),
                identity.provider
            ),
        };
        Some((self.sign_session(&payload)?, ttl))
    }

    fn visibility(&self, user: &mut Identity) -> Option<Visibility> {
        if !user
            .permissions
            .allows(crate::access::Permission::ConsoleRead)
        {
            return None;
        }
        let scope = self.access.scopes.resolve(&user.provider, &user.user)?;
        scope.limit(&mut user.permissions);
        Some(scope)
    }

    fn sign_session(&self, payload: &str) -> Option<String> {
        let mut id = [0u8; 32];
        getrandom::fill(&mut id).ok()?;
        let body = format!("s3.{}.{payload}", hex::encode(id));
        let sig = sign_hmac(&self.session_secret, body.as_bytes());
        Some(format!("{body}|{sig}"))
    }

    fn verify_token(&self, token: &str) -> Option<Identity> {
        let (payload, sig) = token.rsplit_once('|')?;
        let expected = sign_hmac(&self.session_secret, payload.as_bytes());
        if !constant_time_eq(sig.as_bytes(), expected.as_bytes()) {
            return None;
        }
        let (nonce, payload) = payload.strip_prefix("s3.")?.split_once('.')?;
        if nonce.len() != 64 {
            return None;
        }
        if let Some(provider) = &self.oidc {
            return provider.session(payload, &self.access);
        }
        if let Some(data) = payload.strip_prefix("g2.").filter(|s| !s.contains('|')) {
            let groups = self.access.groups.as_ref()?;
            let (user, exp, fingerprint, matched): (String, u64, String, BTreeSet<usize>) =
                serde_json::from_slice(&hex::decode(data).ok()?).ok()?;
            if now_secs() >= exp || fingerprint != groups.fingerprint {
                return None;
            }
            return Some(Identity {
                user,
                provider: "ldap".into(),
                permissions: groups.resolve(&matched)?,
                groups: matched,
            });
        }
        // Never upgrade a bind-only session to LDAP group access.
        let mut parts = payload.split('|');
        let (user, provider, exp) = (
            parts.next()?,
            parts.next()?,
            parts.next()?.parse::<u64>().ok()?,
        );
        if parts.next().is_some()
            || now_secs() >= exp
            || !(provider == "local" || (provider == "ldap" && self.access.groups.is_none()))
        {
            return None;
        }
        let username = String::from_utf8(hex::decode(user).ok()?).ok()?;
        Some(self.identity(&username, provider))
    }

    async fn session(&self, token: Option<String>) -> replicator_core::Result<Option<Identity>> {
        if !self.enabled {
            return Ok(None);
        }
        let Some(token) = token else { return Ok(None) };
        let Some(user) = self.verify_token(&token) else {
            return Ok(None);
        };
        let configured = match user.provider.as_str() {
            "local" => {
                self.local_user.as_deref() == Some(user.user.as_str())
                    && self
                        .local_password
                        .as_ref()
                        .is_some_and(|pw| !pw.trim().is_empty())
            }
            "ldap" => self.ldap_url.is_some() && self.ldap_bind_dn_template.is_some(),
            "oidc" => self.oidc.is_some(),
            _ => false,
        };
        if !configured {
            return Ok(None);
        }
        Ok(self.registry.active(&digest(&token)).await?.then_some(user))
    }
}

#[derive(Debug, Deserialize)]
pub struct LoginRequest {
    pub username: String,
    pub password: String,
    #[serde(default = "default_provider")]
    pub provider: String,
}

fn default_provider() -> String {
    "auto".to_string()
}

#[derive(Debug, Serialize)]
pub struct SessionInfo {
    pub auth_enabled: bool,
    pub role: Option<&'static str>,
    pub permissions: Permissions,
    pub authenticated: bool,
    pub username: Option<String>,
    pub provider: Option<String>,
    pub local_enabled: bool,
    pub ldap_enabled: bool,
    pub oidc_enabled: bool,
    pub scoped: bool,
}

pub fn extract_session_token(req: &Request) -> Option<String> {
    if let Some(auth_hdr) = req.headers().get(header::AUTHORIZATION) {
        if let Ok(s) = auth_hdr.to_str() {
            if let Some(tok) = s.strip_prefix("Bearer ") {
                return Some(tok.trim().to_string());
            }
        }
    }
    if let Some(cookie_hdr) = req.headers().get(header::COOKIE) {
        if let Ok(s) = cookie_hdr.to_str() {
            for part in s.split(';') {
                let trimmed = part.trim();
                if let Some(val) = trimmed.strip_prefix("defnex_session=") {
                    return Some(val.to_string());
                }
            }
        }
    }
    None
}

pub async fn require_auth_middleware(
    State(auth): State<Arc<AuthConfig>>,
    mut req: Request,
    next: Next,
) -> Response {
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str())
        .unwrap_or("")
        .to_owned();
    if matches!(route.as_str(), "/healthz" | "/readyz") {
        return next.run(req).await;
    }
    let peer = auth.network.peer(&req);
    if !auth.enabled {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let login = matches!(
        route.as_str(),
        "/api/auth/login" | "/api/auth/oidc/callback"
    );
    let public = matches!(
        route.as_str(),
        "/login" | "/api/auth/login" | "/api/auth/oidc/start" | "/api/auth/oidc/callback"
    );
    let mut blocked = if peer.is_none() {
        Some(StatusCode::FORBIDDEN.into_response())
    } else {
        None
    };
    if let Some(ip) = peer.filter(|_| {
        auth.enabled && matches!(route.as_str(), "/api/auth/login" | "/api/auth/oidc/start")
    }) {
        blocked = match auth
            .registry
            .admit(&digest(&format!("ip:{ip}")), auth.network.per_ip)
            .await
        {
            Ok(true) => None,
            Ok(false) => Some(limited()),
            Err(_) => Some(unavailable()),
        };
    }
    let mut identity = if blocked.is_some() || (login && auth.enabled) {
        None
    } else {
        match auth.session(extract_session_token(&req)).await {
            Ok(user) => user,
            Err(_) => {
                blocked = Some(unavailable());
                None
            }
        }
    };

    let visibility = identity.as_mut().and_then(|u| auth.visibility(u));
    if visibility.is_none() {
        identity = None;
    }
    let mut in_scope = true;
    if let Some(scope) = &visibility {
        if scope.restricted() && (route.starts_with("/api/jobs/") || route == "/metrics") {
            in_scope = false;
        }
        req.extensions_mut().insert(scope.clone());
    }
    let method = req.method().clone();
    let required = policy(method.as_str(), &route);
    let context = Context::default();
    if route.contains("{id}") {
        if let Ok(Path(params)) = req.extract_parts::<Path<BTreeMap<String, String>>>().await {
            if let Some(id) = params.get("id") {
                context.target("job_id", id);
                if route.starts_with("/api/jobs/") {
                    in_scope = visibility.as_ref().is_some_and(|s| s.permits(id));
                    if !in_scope {
                        context.target("scope", "denied");
                    }
                }
            }
            if let Some(operation) = params.get("action") {
                context.target("operation", operation);
            }
        }
    }
    req.extensions_mut().insert(context.clone());
    let mut response = if let Some(response) = blocked {
        response
    } else if public {
        if let Some(user) = &identity {
            req.extensions_mut().insert(user.clone());
        }
        next.run(req).await
    } else if let Some(user) = &identity {
        if in_scope
            && user
                .permissions
                .allows(crate::access::Permission::ConsoleRead)
            && required.is_some_and(|p| user.permissions.allows(p))
        {
            context.set_actor(user);
            req.extensions_mut().insert(user.clone());
            req.extensions_mut().insert(user.permissions.clone());
            next.run(req).await
        } else {
            (
                StatusCode::FORBIDDEN,
                Json(json!({"error":"insufficient permissions"})),
            )
                .into_response()
        }
    } else if route == "/" && (method == "GET" || method == "HEAD") {
        axum::response::Redirect::to("/login").into_response()
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"authentication required"})),
        )
            .into_response()
    };
    if login && auth.enabled {
        // Only a successful login handler can supply a verified principal.
        identity = response.extensions_mut().remove::<Identity>();
    }
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    headers.insert(
        header::X_FRAME_OPTIONS,
        axum::http::HeaderValue::from_static("DENY"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        axum::http::HeaderValue::from_static("nosniff"),
    );
    let event = Event {
        method: method.as_str(),
        route: &route,
        identity: identity.as_ref(),
        required,
        status: response.status(),
    };
    auth.access
        .record(event.line(&context, auth.access.groups.as_ref()))
        .await;
    response
}

pub async fn session_handler(
    State(auth): State<Arc<AuthConfig>>,
    req: Request,
) -> Json<SessionInfo> {
    let session = req.extensions().get::<Identity>().cloned();
    Json(SessionInfo {
        scoped: req
            .extensions()
            .get::<Visibility>()
            .is_some_and(Visibility::restricted),
        auth_enabled: auth.enabled,
        role: session.as_ref().map(Identity::role),
        authenticated: session.is_some(),
        username: session.as_ref().map(|s| s.user.clone()),
        provider: session.as_ref().map(|s| s.provider.clone()),
        permissions: session.map(|s| s.permissions).unwrap_or_default(),
        oidc_enabled: auth.oidc.is_some(),
        local_enabled: auth.oidc.is_none()
            && auth.local_user.is_some()
            && auth.local_password.is_some(),
        ldap_enabled: auth.oidc.is_none()
            && auth.ldap_url.is_some()
            && auth.ldap_bind_dn_template.is_some(),
    })
}

pub async fn login_handler(
    State(auth): State<Arc<AuthConfig>>,
    axum::Extension(audit): axum::Extension<Context>,
    Json(body): Json<LoginRequest>,
) -> Response {
    if !auth.enabled {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    if auth.oidc.is_some() {
        return (StatusCode::FORBIDDEN, Json(json!({"error":"SSO required"}))).into_response();
    }
    if body.username.is_empty()
        || body.username.len() > 256
        || body.username.chars().any(char::is_control)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let key = digest(&format!("user:{}", body.username.trim().to_lowercase()));
    match auth.registry.admit(&key, auth.network.per_user).await {
        Ok(true) => {}
        Ok(false) => return limited(),
        Err(_) => return unavailable(),
    }
    let provider = body.provider.to_ascii_lowercase();
    let result = if matches!(provider.as_str(), "local" | "auto")
        && auth.verify_local(&body.username, &body.password)
    {
        Ok(auth.identity(&body.username, "local"))
    } else if matches!(provider.as_str(), "ldap" | "auto") && auth.ldap_url.is_some() {
        tokio::time::timeout(
            Duration::from_secs(10),
            auth.verify_ldap(&body.username, &body.password),
        )
        .await
        .unwrap_or(Err(LoginError::Directory))
    } else {
        Err(LoginError::Invalid)
    };
    let identity = match result {
        Ok(identity) => identity,
        Err(error) => {
            audit.target("attempted_user", &body.username);
            audit.target(
                "attempted_provider",
                match provider.as_str() {
                    "local" => "local",
                    "ldap" => "ldap",
                    "auto" if auth.ldap_url.is_some() => "ldap",
                    "auto" => "local",
                    _ => "unknown",
                },
            );
            let (status, message) = match error {
                LoginError::Invalid => (StatusCode::UNAUTHORIZED, "invalid username or password"),
                LoginError::NoGroup => (StatusCode::FORBIDDEN, "no matching LDAP group"),
                LoginError::Directory => {
                    (StatusCode::BAD_GATEWAY, "LDAP authentication unavailable")
                }
            };
            return (status, Json(json!({"error": message}))).into_response();
        }
    };
    let mut identity = identity;
    if auth.visibility(&mut identity).is_none()
        || !identity
            .permissions
            .allows(crate::access::Permission::ConsoleRead)
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"no console scope assigned"})),
        )
            .into_response();
    }
    let Some((token, ttl)) = auth.issue_token(&identity) else {
        return unavailable();
    };
    if auth
        .registry
        .add(digest(&token), &identity.provider, &identity.user, ttl)
        .await
        .is_err()
    {
        return unavailable();
    }
    let cookie = format!("defnex_session={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={ttl}");
    (
        StatusCode::OK,
        axum::Extension(identity.clone()),
        [(header::SET_COOKIE, cookie)],
        Json(json!({
            "authenticated": true,
            "username": identity.user,
            "provider": identity.provider,
            "role": identity.permissions.label(),
            "permissions": identity.permissions,
            "token": token,
        })),
    )
        .into_response()
}

pub async fn logout_handler(State(auth): State<Arc<AuthConfig>>, req: Request) -> Response {
    if let Some(token) = extract_session_token(&req) {
        if auth
            .registry
            .revoke(&Revoke::Session { id: digest(&token) })
            .await
            .is_err()
        {
            return unavailable();
        }
    }
    (
        StatusCode::OK,
        [(
            header::SET_COOKIE,
            "defnex_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0".to_string(),
        )],
        Json(json!({ "authenticated": false })),
    )
        .into_response()
}

fn sign_hmac(secret: &[u8], data: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC key");
    mac.update(data);
    hex::encode(mac.finalize().into_bytes())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn every_console_requires_an_enabled_login_provider() {
        let mut cfg = AuthConfig::disabled();
        cfg.local_user = Some("admin".into());
        cfg.local_password = Some("fixture".into());
        assert!(cfg.require_login().is_err());
        cfg.enabled = true;
        assert!(cfg.require_login().is_err());
        cfg.access = Access::test_roles(r#"{"local:admin":"admin","ldap:ada":"viewer"}"#);
        assert!(cfg.require_login().is_ok());
        cfg.local_password = Some("  ".into());
        assert!(cfg.require_login().is_err());
        cfg.ldap_url = Some("ldaps://directory.example".into());
        assert!(cfg.require_login().is_err());
        cfg.ldap_bind_dn_template = Some("uid=static,dc=example".into());
        assert!(cfg.require_login().is_err());
        cfg.ldap_bind_dn_template = Some("uid={username},dc=example".into());
        assert!(cfg.require_login().is_ok());
    }

    #[test]
    fn session_hmac_matches_fixed_sha256_vector() {
        assert_eq!(
            sign_hmac(b"test-only", b"fixture"),
            "5f30b660ecb78b6efe75aee00546f160726c89f202ecd9a5fd270dc2fa80bdca"
        );
    }

    #[test]
    fn local_auth_and_session_tokens_work_with_sha256_and_plain() {
        let mut cfg = AuthConfig::disabled();
        cfg.enabled = true;
        cfg.local_user = Some("admin".to_string());
        let hash = hex::encode(Sha256::digest(b"s3cr3t"));
        cfg.local_password = Some(format!("sha256:{hash}"));

        assert!(cfg.verify_local("admin", "s3cr3t"));
        assert!(!cfg.verify_local("admin", "wrong"));

        let admin = cfg.identity("admin", "local");
        let (tok, _) = cfg.issue_token(&admin).unwrap();
        assert_eq!(cfg.verify_token(&tok), Some(admin));
        assert!(cfg.verify_token(&format!("{tok}tampered")).is_none());
    }

    #[test]
    fn group_sessions_are_bound_to_the_policy_and_expire() {
        use crate::access::{GroupPolicy, Permission};
        let mut cfg = AuthConfig::disabled();
        cfg.enabled = true;
        let user = "ada";
        let (legacy, _) = cfg.issue_token(&cfg.identity(user, "ldap")).unwrap();
        let (local, _) = cfg.issue_token(&cfg.identity(user, "local")).unwrap();
        let configure =
            |raw| Some(GroupPolicy::parse(raw, "ldaps://test", "uid={username},dc=test").unwrap());
        cfg.access.groups = configure(r#"{"cn=ops":["job.stop"]}"#);
        assert!(cfg.verify_token(&legacy).is_none());
        assert_eq!(cfg.verify_token(&local), Some(cfg.identity(user, "local")));
        let policy = cfg.access.groups.as_ref().unwrap();
        let groups = policy.matched(["cn=ops".into()].iter());
        let permissions = policy.resolve(&groups).unwrap();
        let identity = Identity {
            user: user.into(),
            provider: "ldap".into(),
            permissions,
            groups,
        };
        let (token, ttl) = cfg.issue_token(&identity).unwrap();
        assert_eq!(ttl, 900);
        let restored = cfg.verify_token(&token).unwrap();
        assert!(restored.permissions.allows(Permission::JobStop));
        assert!(!restored.permissions.allows(Permission::JobStart));
        let forged = token.replace(&hex::encode("[0]"), &hex::encode("[1]"));
        assert_ne!(forged, token);
        assert!(cfg.verify_token(&forged).is_none());
        cfg.session_ttl_secs = 0;
        assert!(cfg
            .verify_token(&cfg.issue_token(&identity).unwrap().0)
            .is_none());
        cfg.access.groups = configure(r#"{"cn=ops":["viewer"]}"#);
        assert!(cfg.verify_token(&token).is_none());
        cfg.access.groups = None;
        assert!(cfg.verify_token(&token).is_none());
    }

    #[tokio::test]
    async fn ldap_search_uses_the_bound_dn_and_requires_success() {
        use crate::access::{GroupPolicy, Permission};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ldap://{}", listener.local_addr().unwrap());
        let template = "uid={username},dc=t";
        let mut cfg = AuthConfig::disabled();
        cfg.enabled = true;
        cfg.access.groups =
            Some(GroupPolicy::parse(r#"{"cn=ops":["job.stop"]}"#, &url, template).unwrap());
        cfg.ldap_url = Some(url);
        cfg.ldap_bind_dn_template = Some(template.into());

        let server = tokio::spawn(async move {
            for code in [0, 50] {
                let (mut sock, _) = listener.accept().await.unwrap();
                for tag in [0x60, 0x63] {
                    // Both fixture requests fit in a short-form BER sequence.
                    assert_eq!(sock.read_u8().await.unwrap(), 0x30);
                    let mut body = vec![0; sock.read_u8().await.unwrap() as usize];
                    sock.read_exact(&mut body).await.unwrap();
                    assert_eq!(body[3], tag);
                    let dn = br"uid=a\2cb,dc=t";
                    assert!(body.windows(dn.len()).any(|w| w == dn));
                    if tag == 0x60 {
                        sock.write_all(b"\x30\x0c\x02\x01\x01\x61\x07\x0a\x01\x00\x04\x00\x04\x00")
                            .await
                            .unwrap();
                    } else {
                        assert!(body.windows(8).any(|w| w == b"memberOf"));
                        // One entry followed by SearchResultDone. Partial results must grant nothing.
                        sock.write_all(b"\x30\x2d\x02\x01\x02\x64\x28\x04\x0euid=a\\2cb,dc=t\x30\x16\x30\x14\x04\x08memberOf\x31\x08\x04\x06cn=ops").await.unwrap();
                        sock.write_all(&[0x30, 12, 2, 1, 2, 0x65, 7, 10, 1, code, 4, 0, 4, 0])
                            .await
                            .unwrap();
                    }
                }
            }
        });
        let identity = cfg.verify_ldap("a,b", "pw").await.unwrap();
        assert!(identity.permissions.allows(Permission::JobStop));
        assert!(!identity.permissions.allows(Permission::JobStart));
        assert_eq!(
            cfg.verify_ldap("a,b", "pw").await,
            Err(LoginError::Directory)
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn ldap_simple_bind_authenticates_against_mock_ldap_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 512];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let ok = buf[..n].windows(6).any(|w| w == b"ldapPw");
                let code = if ok { 0x00 } else { 49 };
                let resp = [
                    0x30, 0x0c, 0x02, 0x01, 0x01, 0x61, 0x07, 0x0a, 0x01, code, 0x04, 0x00, 0x04,
                    0x00,
                ];
                let _ = sock.write_all(&resp).await;
            }
        });

        let mut cfg = AuthConfig::disabled();
        cfg.enabled = true;
        cfg.ldap_url = Some(format!("ldap://{addr}"));
        cfg.ldap_bind_dn_template = Some("uid={username},ou=users,dc=defnex,dc=io".to_string());

        assert_eq!(
            cfg.verify_ldap("murat", "ldapPw").await,
            Ok(cfg.identity("murat", "ldap"))
        );
    }
}
