use crate::access::{policy, Access, Role};
use axum::{
    extract::{MatchedPath, Path},
    RequestExt,
};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone)]
pub struct AuthConfig {
    pub access: Access,
    pub enabled: bool,
    pub local_user: Option<String>,
    pub local_password: Option<String>,
    pub ldap_url: Option<String>,
    pub ldap_bind_dn_template: Option<String>,
    pub session_secret: Vec<u8>,
    pub session_ttl_secs: u64,
}

impl AuthConfig {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn disabled() -> Self {
        Self {
            enabled: false,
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
        if username != expected_user || expected_pw.is_empty() {
            return false;
        }
        if let Some(hex_hash) = expected_pw.strip_prefix("sha256:") {
            let actual = hex::encode(Sha256::digest(password.as_bytes()));
            constant_time_eq(actual.as_bytes(), hex_hash.trim().as_bytes())
        } else {
            constant_time_eq(password.as_bytes(), expected_pw.as_bytes())
        }
    }

    pub async fn verify_ldap(&self, username: &str, password: &str) -> Result<bool, String> {
        let (Some(url), Some(template)) = (
            self.ldap_url.as_deref().filter(|s| !s.trim().is_empty()),
            self.ldap_bind_dn_template
                .as_deref()
                .filter(|s| !s.trim().is_empty()),
        ) else {
            return Err("LDAP is not configured".to_string());
        };
        if username.trim().is_empty() || password.is_empty() {
            return Ok(false);
        }
        let escaped_user = escape_ldap_dn_value(username.trim());
        let bind_dn = template.replace("{username}", &escaped_user);
        ldap_simple_bind(url, &bind_dn, password).await
    }

    pub fn issue_token(&self, username: &str, provider: &str) -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let exp = now.saturating_add(self.session_ttl_secs);
        let payload = format!("{username}|{provider}|{exp}");
        let sig = sign_hmac(&self.session_secret, payload.as_bytes());
        format!("{payload}|{sig}")
    }

    pub fn verify_token(&self, token: &str) -> Option<(String, String)> {
        let parts: Vec<&str> = token.split('|').collect();
        if parts.len() != 4 {
            return None;
        }
        let (user, provider, exp_str, sig) = (parts[0], parts[1], parts[2], parts[3]);
        let exp: u64 = exp_str.parse().ok()?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if now > exp {
            return None;
        }
        let payload = format!("{user}|{provider}|{exp_str}");
        let expected_sig = sign_hmac(&self.session_secret, payload.as_bytes());
        if constant_time_eq(sig.as_bytes(), expected_sig.as_bytes()) {
            Some((user.to_string(), provider.to_string()))
        } else {
            None
        }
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
    pub role: Option<Role>,
    pub authenticated: bool,
    pub username: Option<String>,
    pub provider: Option<String>,
    pub local_enabled: bool,
    pub ldap_enabled: bool,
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
    if matches!(
        route.as_str(),
        "/" | "/healthz"
            | "/readyz"
            | "/metrics"
            | "/api/auth/login"
            | "/api/auth/session"
            | "/api/auth/logout"
    ) {
        return next.run(req).await;
    }
    let (user, provider) = if auth.enabled {
        let Some(identity) = extract_session_token(&req).and_then(|t| auth.verify_token(&t)) else {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"authentication required"})),
            )
                .into_response();
        };
        identity
    } else {
        ("anonymous".into(), "none".into())
    };
    let role = auth.access.role(&provider, &user);
    let (required, action) = policy(req.method().as_str(), &route);
    let id = if route.starts_with("/api/jobs/") {
        req.extract_parts::<Path<String>>().await.ok().map(|v| v.0)
    } else {
        None
    };
    req.extensions_mut().insert(role);
    let response = if role < required {
        (
            StatusCode::FORBIDDEN,
            Json(json!({"error":"insufficient permissions"})),
        )
            .into_response()
    } else {
        next.run(req).await
    };
    if let Some(action) = action {
        auth.access
            .record(
                &user,
                &provider,
                role,
                action,
                id.as_deref(),
                response.status(),
            )
            .await;
    }
    response
}

pub async fn session_handler(
    State(auth): State<Arc<AuthConfig>>,
    req: Request,
) -> Json<SessionInfo> {
    let (authenticated, username, provider) = if !auth.enabled {
        (
            true,
            Some("anonymous".to_string()),
            Some("none".to_string()),
        )
    } else if let Some(tok) = extract_session_token(&req) {
        match auth.verify_token(&tok) {
            Some((u, p)) => (true, Some(u), Some(p)),
            None => (false, None, None),
        }
    } else {
        (false, None, None)
    };

    Json(SessionInfo {
        auth_enabled: auth.enabled,
        role: username
            .as_deref()
            .zip(provider.as_deref())
            .map(|(u, p)| auth.access.role(p, u)),
        authenticated,
        username,
        provider,
        local_enabled: auth.local_user.is_some() && auth.local_password.is_some(),
        ldap_enabled: auth.ldap_url.is_some() && auth.ldap_bind_dn_template.is_some(),
    })
}

pub async fn login_handler(
    State(auth): State<Arc<AuthConfig>>,
    Json(body): Json<LoginRequest>,
) -> Response {
    if !auth.enabled {
        return Json(json!({ "authenticated": true, "provider": "none" })).into_response();
    }

    let provider_choice = body.provider.to_ascii_lowercase();
    let mut authed_provider: Option<&'static str> = None;

    if (provider_choice == "local" || provider_choice == "auto")
        && auth.verify_local(&body.username, &body.password)
    {
        authed_provider = Some("local");
    }

    if authed_provider.is_none()
        && (provider_choice == "ldap" || provider_choice == "auto")
        && auth.ldap_url.is_some()
    {
        match auth.verify_ldap(&body.username, &body.password).await {
            Ok(true) => authed_provider = Some("ldap"),
            Ok(false) => {}
            Err(err) => {
                if provider_choice == "ldap" {
                    return (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({ "error": format!("LDAP error: {err}") })),
                    )
                        .into_response();
                }
            }
        }
    }

    let Some(provider) = authed_provider else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "invalid username or password" })),
        )
            .into_response();
    };

    let token = auth.issue_token(&body.username, provider);
    let cookie = format!(
        "defnex_session={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}",
        auth.session_ttl_secs
    );
    (
        StatusCode::OK,
        [(header::SET_COOKIE, cookie)],
        Json(json!({
            "authenticated": true,
            "username": body.username,
            "provider": provider,
            "token": token,
        })),
    )
        .into_response()
}

pub async fn logout_handler() -> Response {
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

fn escape_ldap_dn_value(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(ch, ',' | '+' | '"' | '\\' | '<' | '>' | ';') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Pure-Rust LDAPv3 Simple Bind over TCP (`ldap://host:port`) or TLS (`ldaps://host:port`).
async fn ldap_simple_bind(url: &str, bind_dn: &str, password: &str) -> Result<bool, String> {
    let (use_tls, rest) = if let Some(r) = url.strip_prefix("ldaps://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("ldap://") {
        (false, r)
    } else {
        (false, url)
    };
    let host_port = rest.split('/').next().unwrap_or(rest);
    let addr = if host_port.contains(':') {
        host_port.to_string()
    } else if use_tls {
        format!("{host_port}:636")
    } else {
        format!("{host_port}:389")
    };

    let packet = encode_ldap_bind_request(1, bind_dn, password);
    let tcp = TcpStream::connect(&addr)
        .await
        .map_err(|e| format!("failed to connect to LDAP '{addr}': {e}"))?;

    let mut resp_buf = [0u8; 256];
    let n = if use_tls {
        let host_only = host_port.split(':').next().unwrap_or(host_port);
        let connector = tokio_native_tls::native_tls::TlsConnector::new()
            .map_err(|e| format!("LDAP TLS init failed: {e}"))?;
        let connector = tokio_native_tls::TlsConnector::from(connector);
        let mut tls_stream = connector
            .connect(host_only, tcp)
            .await
            .map_err(|e| format!("LDAP TLS handshake failed: {e}"))?;
        tls_stream
            .write_all(&packet)
            .await
            .map_err(|e| format!("LDAP write failed: {e}"))?;
        tls_stream
            .read(&mut resp_buf)
            .await
            .map_err(|e| format!("LDAP read failed: {e}"))?
    } else {
        let mut tcp = tcp;
        tcp.write_all(&packet)
            .await
            .map_err(|e| format!("LDAP write failed: {e}"))?;
        tcp.read(&mut resp_buf)
            .await
            .map_err(|e| format!("LDAP read failed: {e}"))?
    };

    parse_ldap_bind_response(&resp_buf[..n])
}

fn ber_len(len: usize) -> Vec<u8> {
    if len < 0x80 {
        vec![len as u8]
    } else if len <= 0xFF {
        vec![0x81, len as u8]
    } else {
        vec![0x82, (len >> 8) as u8, (len & 0xFF) as u8]
    }
}

fn ber_tlv(tag: u8, val: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&ber_len(val.len()));
    out.extend_from_slice(val);
    out
}

pub fn encode_ldap_bind_request(message_id: u8, bind_dn: &str, password: &str) -> Vec<u8> {
    let mut bind_body = Vec::new();
    bind_body.extend_from_slice(&[0x02, 0x01, 0x03]); // INTEGER version = 3
    bind_body.extend_from_slice(&ber_tlv(0x04, bind_dn.as_bytes())); // OCTET STRING name
    bind_body.extend_from_slice(&ber_tlv(0x80, password.as_bytes())); // [0] simple auth

    let mut msg_body = Vec::new();
    msg_body.extend_from_slice(&[0x02, 0x01, message_id]); // INTEGER messageID
    msg_body.extend_from_slice(&ber_tlv(0x60, &bind_body)); // [APPLICATION 0] BindRequest
    ber_tlv(0x30, &msg_body) // SEQUENCE
}

pub fn parse_ldap_bind_response(bytes: &[u8]) -> Result<bool, String> {
    // Expect SEQUENCE { INTEGER msgId, [APPLICATION 1] BindResponse { ENUMERATED resultCode, ... } }
    if bytes.len() < 7 || bytes[0] != 0x30 {
        return Err("invalid LDAP BindResponse".to_string());
    }
    // Locate BindResponse tag 0x61
    let Some(pos) = bytes.iter().position(|&b| b == 0x61) else {
        return Err("missing BindResponse tag".to_string());
    };
    let rest = &bytes[pos + 1..];
    if rest.is_empty() {
        return Err("truncated BindResponse".to_string());
    }
    let len_offset = if rest[0] & 0x80 == 0 {
        1
    } else {
        1 + (rest[0] & 0x7F) as usize
    };
    let body = rest.get(len_offset..).unwrap_or(&[]);
    if body.len() >= 3 && body[0] == 0x0A && body[1] == 0x01 {
        Ok(body[2] == 0x00) // 0 = success, 49 = invalidCredentials
    } else {
        Err("malformed LDAP BindResponse resultCode".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let tok = cfg.issue_token("admin", "local");
        assert_eq!(
            cfg.verify_token(&tok),
            Some(("admin".to_string(), "local".to_string()))
        );
        assert!(cfg.verify_token(&format!("{tok}tampered")).is_none());
    }

    #[test]
    fn ldap_ber_bind_encode_and_response_decode_work() {
        let pkt = encode_ldap_bind_request(1, "uid=murat,ou=users,dc=defnex,dc=io", "pw123");
        assert_eq!(pkt[0], 0x30);
        assert!(pkt.windows(5).any(|w| w == b"pw123"));

        // Minimal BindResponse: 30 0c 02 01 01 61 07 0a 01 00 04 00 04 00
        let ok_resp = [
            0x30, 0x0c, 0x02, 0x01, 0x01, 0x61, 0x07, 0x0a, 0x01, 0x00, 0x04, 0x00, 0x04, 0x00,
        ];
        assert_eq!(parse_ldap_bind_response(&ok_resp), Ok(true));

        let bad_resp = [
            0x30, 0x0c, 0x02, 0x01, 0x01, 0x61, 0x07, 0x0a, 0x01, 49, 0x04, 0x00, 0x04, 0x00,
        ];
        assert_eq!(parse_ldap_bind_response(&bad_resp), Ok(false));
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

        assert_eq!(cfg.verify_ldap("murat", "ldapPw").await, Ok(true));
    }
}
