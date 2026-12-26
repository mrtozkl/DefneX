use super::*;
use aws_lc_rs::{
    rand::SystemRandom,
    rsa::{KeyPair, KeySize},
    signature::{KeyPair as _, RSA_PKCS1_SHA256},
};
use axum::{
    routing::{get, post},
    Form, Json, Router,
};
use serde_json::{json, Value};

fn provider() -> Provider {
    Provider {
        client: reqwest::Client::builder().no_proxy().build().unwrap(),
        config: Discovery {
            issuer: "https://login.example/tenant".into(),
            authorization_endpoint: "https://login.example/authorize".into(),
            token_endpoint: String::new(),
            jwks_uri: String::new(),
        },
        id: "console".into(),
        secret: "test-only".into(),
        redirect: "https://console.example/api/auth/oidc/callback".into(),
        pending: Mutex::default(),
    }
}

fn signed(pair: &KeyPair, claims: &Value) -> String {
    let header = B64.encode(br#"{"alg":"RS256","kid":"first"}"#);
    let data = format!(
        "{header}.{}",
        B64.encode(serde_json::to_vec(claims).unwrap())
    );
    let mut sig = vec![0; pair.public_modulus_len()];
    pair.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        data.as_bytes(),
        &mut sig,
    )
    .unwrap();
    format!("{data}.{}", B64.encode(sig))
}

fn key(pair: &KeyPair) -> Value {
    let pk = pair.public_key();
    json!({"kty":"RSA","kid":"first","use":"sig","alg":"RS256",
        "n":B64.encode(pk.modulus().big_endian_without_leading_zero()),
        "e":B64.encode(pk.exponent().big_endian_without_leading_zero())})
}

#[tokio::test]
async fn signed_mfa_login_binds_browser_and_rejects_replay() {
    let mut idp = provider();
    let (url, cookie) = idp.begin().unwrap();
    let params: HashMap<_, _> = url.query_pairs().into_owned().collect();
    assert_eq!(params["code_challenge_method"], "S256");
    let challenge = params["code_challenge"].clone();
    let state = params["state"].clone();
    assert!(idp.take(&state, &HeaderMap::new()).is_none());
    let pair = KeyPair::generate(KeySize::Rsa2048).unwrap();
    let keys = vec![key(&pair)];
    let claims = json!({"iss":idp.config.issuer,"aud":idp.id,"sub":"operator-id","iat":now_secs(),
        "exp":now_secs()+700,"nonce":params["nonce"],"amr":["pwd","mfa"]});
    {
        let pending = idp.pending.lock().unwrap();
        let flow = &pending[&state];
        assert!(idp.validate(&signed(&pair, &claims), &keys, flow).is_some());
        for (field, bad) in [
            ("nonce", json!("wrong")),
            ("aud", json!("other")),
            ("azp", json!("other")),
            ("iss", json!("https://other.example")),
            ("amr", json!(["pwd"])),
            ("exp", json!(now_secs() - 5)),
            ("iat", json!(now_secs() + 90)),
        ] {
            let mut invalid = claims.clone();
            invalid[field] = bad;
            assert!(
                idp.validate(&signed(&pair, &invalid), &keys, flow)
                    .is_none(),
                "{field}"
            );
        }
        let wrong = KeyPair::generate(KeySize::Rsa2048).unwrap();
        assert!(idp
            .validate(&signed(&wrong, &claims), &keys, flow)
            .is_none());
    }
    let token = signed(&pair, &claims);
    let routes = Router::new()
        .route(
            "/token",
            post(
                move |headers: HeaderMap, Form(fields): Form<HashMap<String, String>>| async move {
                    assert!(headers[header::AUTHORIZATION]
                        .to_str()
                        .unwrap()
                        .starts_with("Basic "));
                    assert_eq!(fields["code"], "one-time-code");
                    assert_eq!(fields["grant_type"], "authorization_code");
                    assert_eq!(
                        B64.encode(Sha256::digest(fields["code_verifier"].as_bytes())),
                        challenge
                    );
                    Json(json!({"id_token":token}))
                },
            ),
        )
        .route(
            "/keys",
            get(move || async move { Json(json!({"keys":keys})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    idp.config.token_endpoint = format!("http://{addr}/token");
    idp.config.jwks_uri = format!("http://{addr}/keys");
    let mock = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let mut auth = AuthConfig::disabled();
    auth.enabled = true;
    auth.access = Access::test_roles(r#"{"oidc:operator-id":"operator"}"#);
    assert!(idp.identity("unmapped", &auth.access).is_none());
    let legacy = auth
        .issue_token(&auth.identity("admin", "local"))
        .unwrap()
        .0;
    auth.oidc = Some(Arc::new(idp));
    assert!(auth.verify_token(&legacy).is_none());
    let auth = Arc::new(auth);
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        cookie.split(';').next().unwrap().parse().unwrap(),
    );
    let params = || {
        Query(Callback {
            code: Some("one-time-code".into()),
            state: Some(state.clone()),
            error: None,
            iss: None,
        })
    };
    let ok = callback(State(auth.clone()), headers.clone(), params()).await;
    assert_eq!(ok.status(), StatusCode::SEE_OTHER);
    let value = ok.headers()[header::SET_COOKIE].to_str().unwrap();
    assert!(value.contains("Secure; HttpOnly"));
    let token = value
        .split(';')
        .next()
        .unwrap()
        .strip_prefix("defnex_session=")
        .unwrap();
    let user = auth.verify_token(token).unwrap();
    assert_eq!(user.role(), "operator");
    assert_eq!(user.provider, "oidc");
    assert_eq!(
        callback(State(auth), headers, params()).await.status(),
        StatusCode::UNAUTHORIZED
    );
    mock.abort();
}

#[test]
fn reject_insecure_or_ambiguous_urls() {
    for url in [
        "http://example.com",
        "https://user@example.com",
        "https://example.com#x",
        "https://example.com?a=b",
    ] {
        assert!(!https(url));
    }
    assert!(https("https://example.com/auth"));
}
