//! Dedicated outbound client. Credentials are read only by the sender.
//! Never surface a URL, provider body, command line or HTTP error text.
use super::{ReplicatorError, Result};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::{header::HeaderValue, Client, Url};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, time::Duration};
use tokio::io::AsyncReadExt;

fn config_error() -> ReplicatorError {
    ReplicatorError::config("Invalid SIEM HTTPS URL, CA, bearer token or signing key file")
}

fn endpoint(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| config_error())?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_none()
    {
        return Err(config_error());
    }
    Ok(url)
}

fn url() -> Result<Url> {
    endpoint(&std::env::var("DEFNEX_SIEM_URL").map_err(|_| config_error())?)
}

pub(super) fn destination() -> Result<String> {
    Ok(hex::encode(Sha256::digest(url()?.as_str().as_bytes())))
}

async fn read(name: &str, limit: u64) -> Result<Vec<u8>> {
    let path = PathBuf::from(std::env::var_os(name).ok_or_else(config_error)?);
    if !path.is_absolute() {
        return Err(config_error());
    }
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await
        .map_err(|_| config_error())?
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| config_error())?;
    if bytes.is_empty() || bytes.len() as u64 > limit {
        return Err(config_error());
    }
    Ok(bytes)
}

pub(super) struct Sender {
    client: Client,
    url: Url,
    key: [u8; 32],
    token: Option<HeaderValue>,
}

impl Sender {
    pub(super) async fn load() -> Result<Self> {
        let url = url()?;
        let mut builder = Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10));
        if std::env::var_os("DEFNEX_SIEM_CA_FILE").is_some() {
            let pem = read("DEFNEX_SIEM_CA_FILE", 262144).await?;
            builder = builder.add_root_certificate(
                reqwest::Certificate::from_pem(&pem).map_err(|_| config_error())?,
            );
        }
        let raw = read("DEFNEX_SIEM_HMAC_KEY_FILE", 128).await?;
        let mut key = [0; 32];
        hex::decode_to_slice(raw.trim_ascii(), &mut key).map_err(|_| config_error())?;
        let token = if std::env::var_os("DEFNEX_SIEM_TOKEN_FILE").is_some() {
            let raw = read("DEFNEX_SIEM_TOKEN_FILE", 8192).await?;
            let value = raw.trim_ascii();
            if value.is_empty() || !value.iter().all(u8::is_ascii_graphic) {
                return Err(config_error());
            }
            let mut header = HeaderValue::from_bytes(&[b"Bearer ".as_slice(), value].concat())
                .map_err(|_| config_error())?;
            header.set_sensitive(true);
            Some(header)
        } else {
            None
        };
        Ok(Self {
            client: builder.build().map_err(|_| config_error())?,
            url,
            key,
            token,
        })
    }

    pub(super) fn fingerprint(&self) -> String {
        hex::encode(Sha256::digest(self.url.as_str().as_bytes()))
    }

    pub(super) async fn post(
        &self,
        stream: &str,
        seq: i64,
        previous: &[u8],
        digest: &[u8],
        payload: &str,
    ) -> Result<()> {
        // Only validated PostgreSQL uuid, integer and hex values precede the
        // original JSON event. Preserve every byte of the chained payload.
        let previous = hex::encode(previous);
        let digest = hex::encode(digest);
        let body = format!(
            r#"{{"type":"defnex.siem.v1","stream_id":"{stream}","sequence":{seq},"previous_sha256":"{previous}","sha256":"{digest}","event":{payload}}}"#
        );
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.key).map_err(|_| config_error())?;
        mac.update(body.as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());
        let mut request = self
            .client
            .post(self.url.clone())
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", format!("{stream}:{seq}"))
            .header("X-Defnex-Signature", format!("sha256={signature}"))
            .body(body);
        if let Some(value) = &self.token {
            request = request.header("Authorization", value.clone());
        }
        let response = request.send().await.map_err(|_| {
            ReplicatorError::transient("SIEM connection failed. Event remains queued")
        })?;
        if !response.status().is_success() {
            return Err(ReplicatorError::transient(format!(
                "SIEM returned HTTP {}. Event remains queued",
                response.status().as_u16()
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restrict_endpoint_and_hide_secrets() {
        assert!(endpoint("https://collector.example:9443/api/audit").is_ok());
        for raw in [
            "http://localhost/private",
            "https://user:private@127.0.0.1",
            "https://example/?token=private",
            "https://example/#private",
        ] {
            assert!(!endpoint(raw).unwrap_err().to_string().contains("private"));
        }
    }
}
