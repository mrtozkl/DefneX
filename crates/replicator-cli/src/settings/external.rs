//! Managed workspace aliases resolve only through operator-configured bindings.
//! Do not derive Debug on records that can contain credential material.
use replicator_core::{ReplicatorError, Result};
use reqwest::{header::HeaderValue, Client, Url};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::AsyncReadExt;

#[derive(Deserialize)]
#[serde(tag = "provider", rename_all = "snake_case", deny_unknown_fields)]
enum Binding {
    Vault {
        mount: String,
        path: String,
        field: String,
    },
    Aws {
        secret_id: String,
        field: Option<String>,
    },
}

fn failed() -> ReplicatorError {
    ReplicatorError::config(
        "External credential unavailable. Check bindings, provider access and field names.",
    )
}

pub(super) fn valid_alias(alias: &str) -> bool {
    (1..=128).contains(&alias.len())
        && alias
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn vault_url(base: &str, mount: &str, path: &str) -> Result<Url> {
    let mut url = Url::parse(base).map_err(|_| failed())?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err(failed());
    }
    let mut parts = url.path_segments_mut().map_err(|_| failed())?;
    parts.push("v1");
    for segment in mount.split('/').chain(["data"]).chain(path.split('/')) {
        if !valid_alias(segment)
            && !(segment.contains('.')
                && !matches!(segment, "." | "..")
                && segment
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c)))
        {
            return Err(failed());
        }
        parts.push(segment);
    }
    drop(parts);
    Ok(url)
}

async fn read_file(path: &Path) -> Result<Vec<u8>> {
    let file = tokio::fs::File::open(path).await.map_err(|_| failed())?;
    let mut data = Vec::new();
    file.take(65537)
        .read_to_end(&mut data)
        .await
        .map_err(|_| failed())?;
    if data.is_empty() || data.len() > 65536 {
        return Err(failed());
    }
    Ok(data)
}

async fn token(path: &Path) -> Result<HeaderValue> {
    let bytes = read_file(path).await?;
    let raw = std::str::from_utf8(&bytes)
        .map_err(|_| failed())?
        .trim_end_matches(['\r', '\n']);
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(failed());
    }
    let mut header = HeaderValue::from_str(raw).map_err(|_| failed())?;
    header.set_sensitive(true);
    Ok(header)
}

fn client() -> reqwest::ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(8))
}

async fn request(
    client: &Client,
    url: Url,
    header: &'static str,
    token_file: &Path,
) -> Result<Value> {
    let mut res = client
        .get(url)
        .header(header, token(token_file).await?)
        .send()
        .await
        .map_err(|_| failed())?;
    if res.status() != reqwest::StatusCode::OK {
        return Err(failed());
    }
    let mut body = Vec::new();
    while let Some(chunk) = res.chunk().await.map_err(|_| failed())? {
        if body.len() + chunk.len() > 256 * 1024 {
            return Err(failed());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| failed())
}

fn select(binding: &Binding, data: &Value) -> Result<String> {
    let value = match binding {
        Binding::Vault { field, .. } => data["data"]["data"][field]
            .as_str()
            .ok_or_else(failed)?
            .to_owned(),
        Binding::Aws { field, .. } => {
            let raw = data["SecretString"].as_str().ok_or_else(failed)?;
            if let Some(name) = field {
                let obj: Value = serde_json::from_str(raw).map_err(|_| failed())?;
                obj[name].as_str().ok_or_else(failed)?.to_owned()
            } else {
                raw.to_owned()
            }
        }
    };
    if value.is_empty() || value.contains('\0') {
        return Err(failed());
    }
    Ok(value)
}

pub(super) struct Resolver {
    bindings: BTreeMap<String, Binding>,
    // Per-resolution cache. Two fields read from the same object always
    // come from the same version. No values survive a job start.
    cache: BTreeMap<String, Value>,
}

impl Resolver {
    pub(super) fn from_env() -> Result<Self> {
        let raw = std::env::var("DEFNEX_SECRET_BINDINGS").map_err(|_| failed())?;
        let bindings: BTreeMap<String, Binding> =
            serde_json::from_str(&raw).map_err(|_| failed())?;
        if bindings.keys().any(|k| !valid_alias(k)) {
            return Err(failed());
        }
        Ok(Self {
            bindings,
            cache: BTreeMap::new(),
        })
    }

    pub(super) async fn get(&mut self, alias: &str) -> Result<String> {
        let binding = self.bindings.get(alias).ok_or_else(failed)?;
        let (url, header, token_file) = match binding {
            Binding::Vault { mount, path, .. } => {
                let base = std::env::var("DEFNEX_VAULT_ADDR").map_err(|_| failed())?;
                let token = std::env::var_os("DEFNEX_VAULT_TOKEN_FILE").ok_or_else(failed)?;
                (
                    vault_url(&base, mount, path)?,
                    "x-vault-token",
                    PathBuf::from(token),
                )
            }
            Binding::Aws { secret_id, .. } => {
                let port = match std::env::var_os("DEFNEX_AWS_AGENT_PORT") {
                    Some(s) => s
                        .to_str()
                        .and_then(|s| s.parse::<u16>().ok())
                        .filter(|p| *p >= 1024)
                        .ok_or_else(failed)?,
                    None => 2773,
                };
                let token = std::env::var_os("DEFNEX_AWS_AGENT_TOKEN_FILE")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| "/var/run/awssmatoken".into());
                let mut url = Url::parse(&format!("http://127.0.0.1:{port}/secretsmanager/get"))
                    .map_err(|_| failed())?;
                url.query_pairs_mut()
                    .append_pair("secretId", secret_id)
                    .append_pair("refreshNow", "true");
                (url, "x-aws-parameters-secrets-token", token)
            }
        };
        if !token_file.is_absolute() {
            return Err(failed());
        }
        if !self.cache.contains_key(url.as_str()) {
            let mut builder = client();
            if matches!(binding, Binding::Vault { .. }) {
                builder = builder.https_only(true);
                if let Some(path) = std::env::var_os("DEFNEX_VAULT_CA_FILE") {
                    let ca = read_file(Path::new(&path)).await?;
                    builder = builder.add_root_certificate(
                        reqwest::Certificate::from_pem(&ca).map_err(|_| failed())?,
                    );
                }
            }
            let http = builder.build().map_err(|_| failed())?;
            let data = request(&http, url.clone(), header, &token_file).await?;
            self.cache.insert(url.to_string(), data);
        }
        select(binding, self.cache.get(url.as_str()).ok_or_else(failed)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn vault_paths_are_explicit_and_provider_responses_are_opaque() {
        let url = vault_url("https://vault.example:8200", "kv", "prod/db").unwrap();
        assert_eq!(
            url.as_str(),
            "https://vault.example:8200/v1/kv/data/prod/db"
        );
        for path in ["../other", "a//b", "db?version=2", "%2e%2e/private"] {
            assert!(vault_url("https://vault.example", "kv", path).is_err());
        }
        assert!(vault_url("http://vault.example", "kv", "test").is_err());
        let v = Binding::Vault {
            mount: "kv".into(),
            path: "prod/db".into(),
            field: "password".into(),
        };
        assert_eq!(
            select(&v, &json!({"data":{"data":{"password":"p${literal}"}}})).unwrap(),
            "p${literal}"
        );
        let err = select(&v, &json!({"error":"private-response"})).unwrap_err();
        assert!(!err.message.contains("private-response"));
    }

    #[tokio::test]
    async fn agent_reads_rotated_token_and_filters_secret_string() {
        use axum::{http::HeaderMap, routing::get, Json, Router};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/secretsmanager/get",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let routes = Router::new().route(
            "/secretsmanager/get",
            get(|headers: HeaderMap| async move {
                let value = headers["x-aws-parameters-secrets-token"].to_str().unwrap();
                Json(json!({"SecretString":json!({"password":value}).to_string()}))
            }),
        );
        let mock = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agent-token");
        let binding = Binding::Aws {
            secret_id: "db".into(),
            field: Some("password".into()),
        };
        let http = client().build().unwrap();
        for expected in ["old", "rotated"] {
            std::fs::write(&path, format!("{expected}\n")).unwrap();
            let value = request(&http, url.clone(), "x-aws-parameters-secrets-token", &path)
                .await
                .unwrap();
            assert_eq!(select(&binding, &value).unwrap(), expected);
        }
        mock.abort();
    }
}
