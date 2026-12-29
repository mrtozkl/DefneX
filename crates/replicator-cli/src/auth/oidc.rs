//! One trusted issuer per console. Authorization code + PKCE, mandatory IdP MFA.
use super::{now_secs, Access, AuthConfig, Identity, Permissions};
use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Extension,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use replicator_core::{ReplicatorError, Result};
use serde::{de::DeserializeOwned, Deserialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use url::Url;

#[cfg(test)]
mod tests;

const CALLBACK: &str = "/api/auth/oidc/callback";
const BINDING: &str = "__Host-defnex-oidc=";
const FLOW_TTL: u64 = 300;

struct Flow {
    browser: String,
    verifier: String,
    nonce: String,
    started: u64,
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
}

pub(crate) struct Provider {
    client: reqwest::Client,
    config: Discovery,
    id: String,
    secret: String,
    redirect: String,
    pending: Mutex<HashMap<String, Flow>>,
}

impl std::fmt::Debug for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Provider").finish_non_exhaustive()
    }
}

fn https(raw: &str) -> bool {
    Url::parse(raw).is_ok_and(|u| {
        u.scheme() == "https"
            && u.host().is_some()
            && u.username().is_empty()
            && u.password().is_none()
            && u.fragment().is_none()
            && u.query().is_none()
    })
}

fn random() -> Option<String> {
    let mut buf = [0u8; 32];
    getrandom::fill(&mut buf).ok()?;
    Some(B64.encode(buf))
}

async fn fetch<T: DeserializeOwned>(req: reqwest::RequestBuilder) -> Option<T> {
    let mut response = req.send().await.ok()?;
    if response.status() != StatusCode::OK {
        return None;
    }
    let mut body = Vec::new();
    while let Some(part) = response.chunk().await.ok()? {
        if body.len() + part.len() > 512 * 1024 {
            return None;
        }
        body.extend_from_slice(&part);
    }
    serde_json::from_slice(&body).ok()
}

impl Provider {
    pub(crate) async fn from_env(enabled: bool, access: &Access) -> Result<Option<Arc<Self>>> {
        let keys = [
            "DEFNEX_OIDC_ISSUER",
            "DEFNEX_OIDC_CLIENT_ID",
            "DEFNEX_OIDC_CLIENT_SECRET",
            "DEFNEX_OIDC_REDIRECT_URI",
        ];
        let ca_file = std::env::var_os("DEFNEX_OIDC_CA_FILE");
        if ca_file.is_none()
            && !keys.iter().any(|k| std::env::var_os(k).is_some())
            && !access.has_oidc_roles()
        {
            return Ok(None);
        }
        let [issuer, id, secret, redirect] = keys.map(|k| std::env::var(k).unwrap_or_default());
        if !enabled
            || !access.has_oidc_roles()
            || id.trim().is_empty()
            || secret.trim().is_empty()
            || !https(&issuer)
            || !https(&redirect)
            || Url::parse(&redirect).map_or(true, |u| u.path() != CALLBACK)
        {
            return Err(ReplicatorError::config("OIDC requires authentication, explicit oidc:subject roles, HTTPS issuer, client ID and secret, and an HTTPS /api/auth/oidc/callback URI"));
        }
        let unavailable = || ReplicatorError::config("cannot verify OIDC discovery settings");
        let mut builder = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(10));
        if let Some(path) = ca_file {
            let invalid = || {
                ReplicatorError::config("DEFNEX_OIDC_CA_FILE must contain trusted PEM certificates")
            };
            let bytes = std::fs::read(path).map_err(|_| invalid())?;
            let certs = reqwest::Certificate::from_pem_bundle(&bytes).map_err(|_| invalid())?;
            if certs.is_empty() {
                return Err(invalid());
            }
            builder = builder.tls_certs_only(certs);
        }
        let client = builder.build().map_err(|_| unavailable())?;
        let config: Discovery = fetch(client.get(format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        )))
        .await
        .ok_or_else(unavailable)?;
        if config.issuer != issuer
            || !https(&config.authorization_endpoint)
            || !https(&config.token_endpoint)
            || !https(&config.jwks_uri)
        {
            return Err(unavailable());
        }
        Ok(Some(Arc::new(Self {
            client,
            config,
            id,
            secret,
            redirect,
            pending: Mutex::default(),
        })))
    }

    fn begin(&self) -> Option<(Url, String)> {
        let state = random()?;
        let flow = Flow {
            browser: random()?,
            verifier: random()?,
            nonce: random()?,
            started: now_secs(),
        };
        let challenge = B64.encode(Sha256::digest(flow.verifier.as_bytes()));
        let mut url = Url::parse(&self.config.authorization_endpoint).ok()?;
        url.query_pairs_mut().extend_pairs([
            ("response_type", "code"),
            ("client_id", &self.id),
            ("scope", "openid"),
            ("redirect_uri", &self.redirect),
            ("state", &state),
            ("nonce", &flow.nonce),
            ("code_challenge", &challenge),
            ("code_challenge_method", "S256"),
        ]);
        let cookie = format!(
            "{BINDING}{}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age={FLOW_TTL}",
            flow.browser
        );
        let mut pending = self.pending.lock().ok()?;
        pending.retain(|_, v| v.started + FLOW_TTL > flow.started);
        if pending.len() >= 1024 {
            return None;
        }
        pending.insert(state, flow);
        Some((url, cookie))
    }

    fn take(&self, state: &str, cookies: &HeaderMap) -> Option<Flow> {
        let browser = cookies
            .get(header::COOKIE)?
            .to_str()
            .ok()?
            .split(';')
            .find_map(|s| s.trim().strip_prefix(BINDING))?;
        let mut pending = self.pending.lock().ok()?;
        let flow = pending.get(state)?;
        if flow.browser != browser || now_secs() >= flow.started + FLOW_TTL {
            return None;
        }
        pending.remove(state)
    }

    async fn exchange(&self, code: &str, flow: &Flow) -> Option<Claims> {
        #[derive(Deserialize)]
        struct Tokens {
            id_token: String,
        }
        #[derive(Deserialize)]
        struct Keys {
            keys: Vec<serde_json::Value>,
        }
        let escape =
            |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
        let tokens: Tokens = fetch(
            self.client
                .post(&self.config.token_endpoint)
                .basic_auth(escape(&self.id), Some(escape(&self.secret)))
                .form(&[
                    ("grant_type", "authorization_code"),
                    ("code", code),
                    ("redirect_uri", &self.redirect),
                    ("code_verifier", &flow.verifier),
                ]),
        )
        .await?;
        let keys: Keys = fetch(self.client.get(&self.config.jwks_uri)).await?;
        self.validate(&tokens.id_token, &keys.keys, flow)
    }

    fn validate(&self, token: &str, keys: &[serde_json::Value], flow: &Flow) -> Option<Claims> {
        let header = decode_header(token).ok()?;
        if header.alg != Algorithm::RS256 || header.crit.is_some() {
            return None;
        }
        let kid = header.kid.filter(|k| !k.is_empty())?;
        let mut candidates = keys.iter().filter(|k| {
            k["kid"] == kid
                && k["kty"] == "RSA"
                && (k.get("use").is_none() || k["use"] == "sig")
                && (k.get("alg").is_none() || k["alg"] == "RS256")
                && k.get("key_ops").is_none_or(|ops| {
                    ops.as_array()
                        .is_some_and(|a| a.iter().any(|v| v == "verify"))
                })
        });
        let jwk = candidates.next()?;
        if candidates.next().is_some() {
            return None;
        }
        let key = DecodingKey::from_rsa_components(jwk["n"].as_str()?, jwk["e"].as_str()?).ok()?;
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_required_spec_claims(&["exp", "iss", "sub", "aud"]);
        validation.set_issuer(&[&self.config.issuer]);
        validation.set_audience(&[&self.id]);
        validation.validate_nbf = true;
        validation.leeway = 0;
        let c = decode::<Claims>(token, &key, &validation).ok()?.claims;
        let now = now_secs();
        let only_client = c.aud == self.id
            || c.aud
                .as_array()
                .is_some_and(|a| a.len() == 1 && a[0] == self.id);
        if !only_client
            || c.azp.as_ref().is_some_and(|v| v != &self.id)
            || c.exp <= now
            || c.iat > now + 30
            || c.iat >= c.exp
            || c.iat + 30 < flow.started
            || c.nonce != flow.nonce
            || !c.amr.iter().any(|m| m == "mfa")
            || c.sub.is_empty()
            || c.sub.len() > 255
            || !c.sub.bytes().all(|b| b.is_ascii_graphic())
        {
            return None;
        }
        Some(c)
    }

    fn identity(&self, user: &str, access: &Access) -> Option<Identity> {
        Some(Identity {
            user: user.into(),
            provider: "oidc".into(),
            permissions: Permissions::for_role(access.oidc_role(user)?),
            groups: Default::default(),
        })
    }

    fn payload(&self, user: &str, exp: u64) -> String {
        let bytes = serde_json::to_vec(&(&self.config.issuer, &self.id, user, exp))
            .expect("OIDC session claims");
        format!("o1.{}", B64.encode(bytes))
    }

    pub(super) fn session(&self, payload: &str, access: &Access) -> Option<Identity> {
        let data = B64.decode(payload.strip_prefix("o1.")?).ok()?;
        let (issuer, client, user, exp): (String, String, String, u64) =
            serde_json::from_slice(&data).ok()?;
        if issuer != self.config.issuer || client != self.id || exp <= now_secs() {
            return None;
        }
        self.identity(&user, access)
    }
}

#[derive(Deserialize)]
struct Claims {
    sub: String,
    aud: serde_json::Value,
    azp: Option<String>,
    exp: u64,
    iat: u64,
    nonce: String,
    amr: Vec<String>,
}

pub(crate) async fn start(State(auth): State<Arc<AuthConfig>>) -> Response {
    let Some(provider) = &auth.oidc else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some((url, cookie)) = provider.begin() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    (
        StatusCode::SEE_OTHER,
        [
            (header::LOCATION, url.to_string()),
            (header::SET_COOKIE, cookie),
            (header::CACHE_CONTROL, "no-store".into()),
            (header::REFERRER_POLICY, "no-referrer".into()),
        ],
    )
        .into_response()
}

#[derive(Deserialize)]
pub(crate) struct Callback {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
    iss: Option<String>,
}

async fn complete(auth: &AuthConfig, params: Callback, headers: &HeaderMap) -> Option<Response> {
    let provider = auth.oidc.as_ref()?;
    let flow = provider.take(params.state.as_deref()?, headers)?;
    if params.error.is_some() || params.iss.is_some_and(|s| s != provider.config.issuer) {
        return None;
    }
    let code = params.code.filter(|c| !c.is_empty() && c.len() <= 8192)?;
    let claims = provider.exchange(&code, &flow).await?;
    let mut user = provider.identity(&claims.sub, &auth.access)?;
    auth.visibility(&mut user)?;
    let ttl = auth
        .session_ttl_secs
        .min(900)
        .min(claims.exp.checked_sub(now_secs())?);
    if ttl == 0 {
        return None;
    }
    let payload = provider.payload(&user.user, now_secs() + ttl);
    let token = auth.sign_session(&payload)?;
    if auth
        .registry
        .add(super::digest(&token), &user.provider, &user.user, ttl)
        .await
        .is_err()
    {
        return Some(super::unavailable());
    }
    let cookie =
        format!("defnex_session={token}; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age={ttl}");
    Some(
        (
            StatusCode::SEE_OTHER,
            Extension(user),
            [(header::LOCATION, "/".into()), (header::SET_COOKIE, cookie)],
        )
            .into_response(),
    )
}

pub(crate) async fn callback(
    State(auth): State<Arc<AuthConfig>>,
    headers: HeaderMap,
    Query(params): Query<Callback>,
) -> Response {
    if auth.oidc.is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut response = complete(&auth, params, &headers).await.unwrap_or_else(|| {
        (
            StatusCode::UNAUTHORIZED,
            "SSO login failed. Verify MFA and role assignment, then sign in again.",
        )
            .into_response()
    });
    let h = response.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    h.append(
        header::SET_COOKIE,
        HeaderValue::from_static(
            "__Host-defnex-oidc=; Path=/; Secure; HttpOnly; SameSite=Lax; Max-Age=0",
        ),
    );
    response
}
