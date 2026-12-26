use super::*;
use crate::metadata::security::Revoke;

pub(super) fn digest(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}

pub(super) fn unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"error":"authentication service unavailable"})),
    )
        .into_response()
}

pub(super) fn limited() -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::RETRY_AFTER, "60")],
        Json(json!({"error":"login limit reached, retry after one minute"})),
    )
        .into_response()
}

pub(crate) async fn list(State(auth): State<Arc<AuthConfig>>, req: Request) -> Response {
    match auth.registry.list().await {
        Ok(sessions) => (
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({
                "current":extract_session_token(&req).map(|s|digest(&s)), "sessions":sessions
            })),
        )
            .into_response(),
        Err(_) => unavailable(),
    }
}

pub(crate) async fn revoke(
    State(auth): State<Arc<AuthConfig>>,
    axum::Extension(audit): axum::Extension<Context>,
    Json(which): Json<Revoke>,
) -> Response {
    match &which {
        Revoke::Session { id } if id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()) => {
            audit.target("session_id", id)
        }
        Revoke::User { provider, username }
            if matches!(provider.as_str(), "ldap" | "local" | "oidc")
                && !username.is_empty()
                && username.len() <= 256 =>
        {
            audit.target("subject_provider", provider);
            audit.target("subject_user", username);
        }
        _ => return StatusCode::BAD_REQUEST.into_response(),
    }
    match auth.registry.revoke(&which).await {
        Ok(count) => Json(json!({"revoked":count})).into_response(),
        Err(_) => unavailable(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn two_logins_in_the_same_second_can_be_revoked_independently() {
        let mut cfg = AuthConfig::disabled();
        cfg.enabled = true;
        cfg.local_user = Some("ada".into());
        cfg.local_password = Some("fixture".into());
        let who = cfg.identity("ada", "local");
        let (a, ttl) = cfg.issue_token(&who).unwrap();
        let (b, _) = cfg.issue_token(&who).unwrap();
        assert_ne!(a, b);
        assert!(cfg.session(Some(a.clone())).await.unwrap().is_none());
        for token in [&a, &b] {
            cfg.registry
                .add(digest(token), "local", "ada", ttl)
                .await
                .unwrap();
        }
        assert_eq!(
            cfg.session(Some(a.clone())).await.unwrap(),
            Some(who.clone())
        );
        assert_eq!(
            cfg.registry
                .revoke(&Revoke::Session { id: digest(&a) })
                .await
                .unwrap(),
            1
        );
        assert!(cfg.session(Some(a)).await.unwrap().is_none());
        assert_eq!(cfg.session(Some(b.clone())).await.unwrap(), Some(who));
        assert_eq!(
            cfg.registry
                .revoke(&Revoke::User {
                    provider: "local".into(),
                    username: "ada".into()
                })
                .await
                .unwrap(),
            1
        );
        assert!(cfg.session(Some(b)).await.unwrap().is_none());
        assert!(cfg.registry.admit("ip", 1).await.unwrap());
        assert!(!cfg.registry.admit("ip", 1).await.unwrap());
        assert!(cfg.registry.admit("other", 1).await.unwrap());
    }
}
