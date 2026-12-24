//! Conditional writes and bounded read-back verification for management archives.
use std::{collections::BTreeMap, ffi::OsString, net::IpAddr, time::Duration};

use chrono::Utc;
use replicator_core::{ReplicatorError, Result};
use reqwest::{header::HeaderValue, Client, Method, RequestBuilder, StatusCode, Url};
use sha2::{Digest, Sha256};

use super::target::sign_sigv4;

/// Independent of replication credentials. Never derive Debug for the signing keys.
#[derive(Clone)]
pub struct ArchiveStore {
    client: Client,
    backup: bool,
    base: Url,
    prefix: String,
    destination: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

fn dns_label(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

// Only unreserved URL characters. Sign the exact path sent to the server.
fn segment(s: &str) -> bool {
    !matches!(s, "" | "." | "..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~'))
}

fn endpoint(raw: &str, allow_http: bool, path_style: bool) -> Result<Url> {
    let invalid = || ReplicatorError::config("Expected a bare HTTPS origin for the S3 endpoint");
    let (_, authority) = raw
        .trim_end_matches('/')
        .split_once("://")
        .ok_or_else(invalid)?;
    if authority.contains(['/', '\\', '@', '?', '#', '%']) || raw.chars().any(char::is_whitespace) {
        return Err(invalid());
    }
    let url = Url::parse(raw).map_err(|_| invalid())?;
    if url.path() != "/" || url.port() == Some(0) || (!path_style && url.domain().is_none()) {
        return Err(invalid());
    }
    if url.scheme() != "https" {
        let host = url.host_str().ok_or_else(invalid)?.trim_matches(['[', ']']);
        if url.scheme() != "http"
            || !allow_http
            || !path_style
            || !host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        {
            return Err(ReplicatorError::config(
                "S3 HTTP requires a loopback IP, path-style addressing and explicit ALLOW_HTTP=true"
            ));
        }
    }
    Ok(url)
}

fn sensitive(value: &str) -> Result<HeaderValue> {
    let mut header = HeaderValue::from_str(value)
        .map_err(|_| ReplicatorError::config("Invalid archive credential header"))?;
    header.set_sensitive(true);
    Ok(header)
}

fn http_error(code: StatusCode) -> ReplicatorError {
    // Never include service error bodies, request URLs or authorization headers.
    let message = format!("S3 archive request returned HTTP {}", code.as_u16());
    if code.is_server_error() || matches!(code.as_u16(), 408 | 409 | 429) {
        ReplicatorError::transient(message)
    } else {
        ReplicatorError::fatal(message)
    }
}

impl ArchiveStore {
    pub fn from_env() -> Result<Option<Self>> {
        Self::from_lookup(|name| std::env::var_os(name))
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<OsString>) -> Result<Option<Self>> {
        Self::from_settings(false, lookup)
    }

    /// Backups may contain all management data. Never inherit log export credentials.
    pub fn backup_from_env() -> Result<Self> {
        Self::from_settings(true, |name| std::env::var_os(name))?.ok_or_else(|| {
            ReplicatorError::config(
                "Configure DEFNEX_BACKUP_S3_BUCKET and dedicated backup credentials",
            )
        })
    }

    fn from_settings(
        backup: bool,
        lookup: impl Fn(&str) -> Option<OsString>,
    ) -> Result<Option<Self>> {
        let namespace = if backup {
            "DEFNEX_BACKUP_S3"
        } else {
            "DEFNEX_ARCHIVE_S3"
        };
        let mut vars = BTreeMap::new();
        for key in [
            "BUCKET",
            "REGION",
            "PREFIX",
            "ENDPOINT",
            "ALLOW_HTTP",
            "PATH_STYLE",
            "ACCESS_KEY_ID",
            "SECRET_ACCESS_KEY",
            "SESSION_TOKEN",
            "CA_FILE",
        ] {
            let name = format!("{namespace}_{key}");
            if let Some(raw) = lookup(&name) {
                let value = raw
                    .into_string()
                    .ok()
                    .filter(|s| s.trim() == s && !s.chars().any(char::is_control))
                    .ok_or_else(|| ReplicatorError::config(format!("Invalid {name}")))?;
                vars.insert(key, value);
            }
        }
        // An entirely empty Compose passthrough is disabled. In a configured
        // installation an empty endpoint must never redirect a MinIO job to AWS.
        if vars.values().all(String::is_empty) {
            return Ok(None);
        }
        if let Some((key, _)) = vars.iter().find(|(_, value)| value.is_empty()) {
            return Err(ReplicatorError::config(format!("Empty {namespace}_{key}")));
        }
        let get = |key: &str| vars.get(key).map(String::as_str);
        let required = |key: &str| {
            get(key)
                .ok_or_else(|| ReplicatorError::config(format!("{namespace}_{key} is required")))
        };
        let flag = |key: &str, default| -> Result<bool> {
            get(key).map_or(Ok(default), |v| {
                v.parse().map_err(|_| {
                    ReplicatorError::config(format!("{namespace}_{key} must be true or false"))
                })
            })
        };
        let bucket = required("BUCKET")?;
        if !(3..=63).contains(&bucket.len())
            || !bucket.split('.').all(dns_label)
            || bucket.parse::<IpAddr>().is_ok()
        {
            return Err(ReplicatorError::config(format!(
                "Invalid {namespace}_BUCKET"
            )));
        }
        let region = get("REGION").unwrap_or("us-east-1");
        if !dns_label(region) {
            return Err(ReplicatorError::config(format!(
                "Invalid {namespace}_REGION"
            )));
        }
        let prefix = get("PREFIX").unwrap_or(if backup {
            "defnex/backups"
        } else {
            "defnex/logs"
        });
        let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
        if prefix.len() > 900 || !prefix.split('/').all(segment) {
            return Err(ReplicatorError::config(format!(
                "Invalid {namespace}_PREFIX"
            )));
        }
        let access_key = required("ACCESS_KEY_ID")?;
        let secret_key = required("SECRET_ACCESS_KEY")?;
        let token = get("SESSION_TOKEN");
        if !access_key
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b',' | b'/'))
            || token.is_some_and(|v| !v.bytes().all(|b| b.is_ascii_graphic()))
        {
            return Err(ReplicatorError::config("Invalid S3 archive credentials"));
        }

        let custom = get("ENDPOINT");
        let path_style = flag("PATH_STYLE", custom.is_some())?;
        let aws = format!("https://s3.{region}.amazonaws.com");
        let mut base = endpoint(
            custom.unwrap_or(&aws),
            flag("ALLOW_HTTP", false)?,
            path_style,
        )?;
        // Credentials and addressing mode may rotate without changing the destination.
        let destination = hex::encode(Sha256::digest(format!("{base}{bucket}/{prefix}")));
        if path_style {
            base.set_path(&format!("/{bucket}/"));
        } else {
            let host = format!("{bucket}.{}", base.domain().unwrap_or_default());
            base.set_host(Some(&host))
                .map_err(|_| ReplicatorError::config("Invalid virtual S3 archive host"))?;
        }
        let mut builder = Client::builder()
            .https_only(base.scheme() == "https")
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .no_gzip()
            .no_deflate()
            .no_brotli()
            .no_zstd();
        if let Some(path) = get("CA_FILE") {
            if base.scheme() != "https" {
                return Err(ReplicatorError::config("Archive CA file requires HTTPS"));
            }
            let invalid = || {
                ReplicatorError::config(format!(
                    "Cannot load PEM certificates from {namespace}_CA_FILE"
                ))
            };
            let pem = std::fs::read(path).map_err(|_| invalid())?;
            let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|_| invalid())?;
            if certs.is_empty() {
                return Err(invalid());
            }
            builder = builder.tls_certs_only(certs);
        }
        let client = builder
            .build()
            .map_err(|_| ReplicatorError::config("Cannot initialize S3 archive HTTP client"))?;
        Ok(Some(Self {
            client,
            backup,
            base,
            prefix: prefix.to_owned(),
            destination,
            region: region.to_owned(),
            access_key: access_key.to_owned(),
            secret_key: secret_key.to_owned(),
            session_token: token.map(str::to_owned),
        }))
    }

    pub fn destination_id(&self) -> String {
        self.destination.clone()
    }

    pub fn object_key(&self, kind: &str, sha256: &str) -> String {
        let extension = match (self.backup, kind) {
            (false, _) => "jsonl.gz",
            (true, "manifests") => "json",
            (true, _) => "part",
        };
        format!("{}/{kind}/{sha256}.{extension}", self.prefix)
    }

    fn request(&self, method: Method, key: &str, digest: &str) -> Result<RequestBuilder> {
        let invalid = || ReplicatorError::config("Invalid S3 archive object key or digest");
        let (path, _) = key.rsplit_once('/').ok_or_else(invalid)?;
        let (_, kind) = path.rsplit_once('/').ok_or_else(invalid)?;
        if key.len() > 1024
            || digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
            || !segment(kind)
            || self.object_key(kind, digest) != key
        {
            return Err(invalid());
        }
        let url = self.base.join(key).map_err(|_| invalid())?;
        let now = Utc::now();
        let date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let hash = if method == Method::PUT {
            digest
        } else {
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        };
        let auth = sign_sigv4(
            method.as_str(),
            url.path(),
            "",
            url.authority(),
            &date,
            &date[..8],
            &self.region,
            &self.access_key,
            &self.secret_key,
            self.session_token.as_deref(),
            hash,
        );
        let mut req = self
            .client
            .request(method, url)
            .header("x-amz-date", date)
            .header("x-amz-content-sha256", hash)
            .header("Authorization", sensitive(&auth)?);
        if let Some(token) = &self.session_token {
            req = req.header("x-amz-security-token", sensitive(token)?);
        }
        Ok(req)
    }

    /// Creation is conditional even on retry. An already existing key is successful
    /// only when a second, independent read proves it contains the expected bytes.
    pub async fn upload_verified(&self, key: &str, body: Vec<u8>) -> Result<()> {
        let digest = hex::encode(Sha256::digest(&body));
        let size = body.len();
        let status = self
            .request(Method::PUT, key, &digest)?
            .header(
                "Content-Type",
                if self.backup {
                    "application/octet-stream"
                } else {
                    "application/gzip"
                },
            )
            .header("If-None-Match", "*")
            .body(body)
            .send()
            .await
            .map_err(|_| ReplicatorError::transient("S3 archive upload failed"))?
            .status();
        if !status.is_success() && status != StatusCode::PRECONDITION_FAILED {
            return Err(http_error(status));
        }
        self.verify(key, &digest, size).await
    }

    pub async fn verify(
        &self,
        key: &str,
        expected_sha256: &str,
        expected_size: usize,
    ) -> Result<()> {
        self.download(key, expected_sha256, Some(expected_size), None)
            .await
    }

    /// Fetch a fresh copy before inspecting archive records. The compressed
    /// budget leaves headroom for gzip framing on an 8 MiB input batch.
    pub async fn read_verified(
        &self,
        key: &str,
        expected_sha256: &str,
        expected_size: usize,
    ) -> Result<Vec<u8>> {
        if !(1..=9 * 1024 * 1024).contains(&expected_size) {
            return Err(ReplicatorError::fatal("Invalid compressed archive length"));
        }
        let mut body = Vec::with_capacity(expected_size);
        self.download(key, expected_sha256, Some(expected_size), Some(&mut body))
            .await?;
        Ok(body)
    }

    /// The trusted ID is the manifest's SHA-256. Limit the first GET even
    /// when the object server omits Content-Length.
    pub async fn backup_manifest(&self, id: &str) -> Result<Vec<u8>> {
        if !self.backup {
            return Err(ReplicatorError::config("A backup destination is required"));
        }
        let mut body = Vec::new();
        self.download(&self.object_key("manifests", id), id, None, Some(&mut body))
            .await?;
        Ok(body)
    }

    async fn download(
        &self,
        key: &str,
        expected_sha256: &str,
        expected_size: Option<usize>,
        mut body: Option<&mut Vec<u8>>,
    ) -> Result<()> {
        let mut response = self
            .request(Method::GET, key, expected_sha256)?
            .header("Accept-Encoding", "identity")
            .header("Cache-Control", "no-cache")
            .send()
            .await
            .map_err(|_| ReplicatorError::transient("S3 archive download failed"))?;
        if response.status() != StatusCode::OK {
            return Err(http_error(response.status()));
        }
        let mismatch = || {
            ReplicatorError::fatal(
                "S3 archive verification failed: object size or SHA-256 mismatch",
            )
        };
        let limit = expected_size.unwrap_or(8 * 1024 * 1024);
        if response
            .content_length()
            .is_some_and(|n| n > limit as u64 || expected_size.is_some_and(|size| n != size as u64))
        {
            return Err(mismatch());
        }
        let mut hash = Sha256::new();
        let mut remaining = limit;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| ReplicatorError::transient("S3 archive body read failed"))?
        {
            remaining = remaining.checked_sub(chunk.len()).ok_or_else(mismatch)?;
            hash.update(&chunk);
            if let Some(bytes) = body.as_mut() {
                bytes.extend_from_slice(&chunk);
            }
        }
        if (expected_size.is_some() && remaining != 0)
            || hex::encode(hash.finalize()) != expected_sha256
        {
            return Err(mismatch());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    fn store(overrides: &[(&str, &str)]) -> Result<ArchiveStore> {
        let mut vars = BTreeMap::from([
            ("BUCKET", "archive-test"),
            ("ACCESS_KEY_ID", "fixture-id"),
            ("SECRET_ACCESS_KEY", "fixture-secret"),
            ("SESSION_TOKEN", "fixture-token"),
        ]);
        vars.extend(overrides.iter().copied());
        ArchiveStore::from_lookup(|name| {
            vars.get(name.strip_prefix("DEFNEX_ARCHIVE_S3_")?)
                .map(OsString::from)
        })?
        .ok_or_else(|| ReplicatorError::config("Missing test settings"))
    }

    #[test]
    fn backup_destination_is_independent_of_log_exports() {
        let backup = ArchiveStore::from_settings(true, |name| {
            Some(
                match name.strip_prefix("DEFNEX_BACKUP_S3_").unwrap() {
                    "BUCKET" => "backup-test",
                    "ACCESS_KEY_ID" => "fixture",
                    "SECRET_ACCESS_KEY" => "test-secret",
                    _ => return None,
                }
                .into(),
            )
        })
        .unwrap()
        .unwrap();
        let id = "a".repeat(64);
        assert_eq!(
            backup.object_key("manifests", &id),
            format!("defnex/backups/manifests/{id}.json")
        );
        assert!(backup
            .request(Method::GET, &backup.object_key("run", &id), &id)
            .is_ok());
        assert!(backup
            .request(
                Method::GET,
                &store(&[]).unwrap().object_key("audit", &id),
                &id
            )
            .is_err());
    }

    #[test]
    fn archive_requires_a_complete_safe_destination() {
        assert!(ArchiveStore::from_lookup(|_| None).unwrap().is_none());
        assert!(ArchiveStore::from_lookup(|_| Some(OsString::new()))
            .unwrap()
            .is_none());
        assert!(
            ArchiveStore::from_lookup(|key| key.ends_with("_PREFIX").then(|| "test".into()))
                .is_err()
        );
        for invalid in [
            ("BUCKET", "bucket/other"),
            ("BUCKET", "archive..test"),
            ("REGION", "a/b"),
            ("SECRET_ACCESS_KEY", ""),
            ("ACCESS_KEY_ID", "invalid\nfixture-id"),
            ("PREFIX", "/root"),
            ("PREFIX", "a/./b"),
            ("PREFIX", "a/../b"),
            ("PREFIX", "a/%2F"),
            ("ENDPOINT", "https://fixture-id:fixture-secret@host"),
            ("ENDPOINT", ""),
            ("ENDPOINT", "https://host?fixture-token"),
            ("ENDPOINT", "https://host/path"),
            ("ENDPOINT", "http://127.0.0.1:9000"),
            ("ALLOW_HTTP", "yes"),
        ] {
            let err = store(&[invalid]).err().unwrap();
            assert!(!err.to_string().contains("fixture-"));
        }
        for invalid in [
            "http://host:9000",
            "http://127.0.0.1.example.com",
            "http://10.0.0.1",
        ] {
            assert!(store(&[("ENDPOINT", invalid), ("ALLOW_HTTP", "true")]).is_err());
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        assert!(store(&[("CA_FILE", file.path().to_str().unwrap())]).is_err());
    }

    #[test]
    fn addressing_and_rotation_keep_the_expected_destination() {
        let aws = store(&[]).unwrap();
        let rotated = store(&[
            ("ENDPOINT", "https://S3.us-east-1.amazonaws.com:443/"),
            ("SECRET_ACCESS_KEY", "rotated"),
            ("PREFIX", "defnex/logs/"),
        ])
        .unwrap();
        assert_eq!(
            aws.base.as_str(),
            "https://archive-test.s3.us-east-1.amazonaws.com/"
        );
        assert_eq!(
            rotated.base.as_str(),
            "https://s3.us-east-1.amazonaws.com/archive-test/"
        );
        assert_eq!(aws.destination_id(), rotated.destination_id());
        assert_ne!(
            aws.destination_id(),
            store(&[("PREFIX", "other")]).unwrap().destination_id()
        );
        let hash = "a".repeat(64);
        let key = aws.object_key("audit", &hash);
        let req = aws
            .request(Method::GET, &key, &hash)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            req.url().path(),
            format!("/defnex/logs/audit/{hash}.jsonl.gz")
        );
        assert!(req.headers()["authorization"].is_sensitive());
        assert!(req.headers()["x-amz-security-token"].is_sensitive());
        for invalid in [
            key.replace("audit", ".."),
            key.replace("logs", "other"),
            key.replace(&hash, "wrong"),
        ] {
            assert!(aws.request(Method::GET, &invalid, &hash).is_err());
        }
    }

    const CONTENT: &[u8] = b"archive bytes";

    async fn exchange(put_status: u16, read_back: &[u8]) -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let store = store(&[("ENDPOINT", &endpoint), ("ALLOW_HTTP", "true")])?;
        let key = store.object_key("runs", &hex::encode(Sha256::digest(CONTENT)));
        let server = async {
            for (method, status, body) in [
                ("PUT", put_status, b"fixture-secret".as_slice()),
                ("GET", 200, read_back),
            ] {
                let mut conn = BufReader::new(listener.accept().await.unwrap().0);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(conn.read_line(&mut headers).await.unwrap() > 0);
                }
                assert!(headers.starts_with(&format!("{method} /archive-test/{key} HTTP/1.1\r\n")));
                let headers = headers.to_ascii_lowercase();
                assert!(headers.contains("authorization: aws4-hmac-sha256 "));
                assert!(headers.contains("x-amz-security-token: fixture-token"));
                if method == "PUT" {
                    assert!(headers.contains("if-none-match: *"));
                    assert!(headers.contains("content-type: application/gzip"));
                    let mut bytes = vec![0; CONTENT.len()];
                    conn.read_exact(&mut bytes).await.unwrap();
                    assert_eq!(bytes, CONTENT);
                }
                let reply = format!(
                    "HTTP/1.1 {status} Test\r\nLocation: /fixture-token\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                conn.get_mut().write_all(reply.as_bytes()).await.unwrap();
                conn.get_mut().write_all(body).await.unwrap();
                if !matches!(put_status, 200 | 412) {
                    break;
                }
            }
        };
        let (_, result) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(server, store.upload_verified(&key, CONTENT.to_vec()))
        })
        .await
        .unwrap();
        result
    }

    #[tokio::test]
    async fn conditional_put_checks_new_and_preexisting_bytes() {
        for code in [200, 412] {
            exchange(code, CONTENT).await.unwrap();
            let corrupted = exchange(code, b"archive byte!").await.unwrap_err();
            assert!(corrupted.message.contains("mismatch"));
            assert!(!corrupted.message.contains("archive byte!"));
        }
        assert!(exchange(200, b"truncated").await.is_err());
    }

    #[tokio::test]
    async fn redirects_and_response_bodies_never_reach_the_caller() {
        for code in [307, 403, 503] {
            let err = exchange(code, b"").await.unwrap_err();
            assert_eq!(err.is_transient(), code == 503);
            assert_eq!(
                err.message,
                format!("S3 archive request returned HTTP {code}")
            );
        }
    }

    #[tokio::test]
    async fn verified_read_returns_only_complete_fresh_objects() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let store = store(&[("ENDPOINT", &endpoint), ("ALLOW_HTTP", "true")]).unwrap();
        let digest = hex::encode(Sha256::digest(CONTENT));
        let key = store.object_key("runs", &digest);
        for invalid in [0, 9 * 1024 * 1024 + 1, usize::MAX] {
            let err = store
                .read_verified(&key, &digest, invalid)
                .await
                .unwrap_err();
            assert_eq!(err.message, "Invalid compressed archive length");
        }
        let server = async {
            for data in [CONTENT, b"archive byte!"] {
                let mut reader = BufReader::new(listener.accept().await.unwrap().0);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(reader.read_line(&mut headers).await.unwrap() > 0);
                }
                assert!(headers.starts_with(&format!("GET /archive-test/{key} HTTP/1.1\r\n")));
                assert!(headers
                    .to_ascii_lowercase()
                    .contains("cache-control: no-cache"));
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    data.len()
                );
                reader.get_mut().write_all(reply.as_bytes()).await.unwrap();
                reader.get_mut().write_all(data).await.unwrap();
            }
        };
        let check = async {
            let bytes = store
                .read_verified(&key, &digest, CONTENT.len())
                .await
                .unwrap();
            assert_eq!(bytes, CONTENT);
            let err = store
                .read_verified(&key, &digest, CONTENT.len())
                .await
                .unwrap_err();
            assert!(err.message.contains("mismatch"));
            assert!(!err.message.contains("archive byte!"));
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(server, check)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn reject_partial_truncated_and_oversized_downloads() {
        for reply in [
            "HTTP/1.1 206 Partial\r\nContent-Length: 13\r\n\r\narchive bytes",
            "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\narchive",
            concat!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
                "d\r\narchive bytes\r\n1\r\nX\r\n0\r\n\r\n"
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let store = store(&[("ENDPOINT", &endpoint), ("ALLOW_HTTP", "true")]).unwrap();
            let digest = hex::encode(Sha256::digest(CONTENT));
            let key = store.object_key("audit", &digest);
            let server = async {
                let mut stream = listener.accept().await.unwrap().0;
                let mut buf = [0u8; 4096];
                assert!(stream.read(&mut buf).await.unwrap() > 0);
                stream.write_all(reply.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            };
            let (_, result) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(server, store.verify(&key, &digest, CONTENT.len()))
            })
            .await
            .unwrap();
            assert!(result.is_err());
        }
    }
}
