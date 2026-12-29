use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::Utc;
use hmac::{Hmac, KeyInit, Mac};
use replicator_core::{
    BatchApplyOutcome, CanonicalValue, EngineKind, MappedBatch, MappedChangeOp, ReplicatorError,
    Result, S3TargetConfig, TargetWriter,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// S3 / S3-compatible object storage target writer using pure-Rust AWS SigV4.
pub struct S3TargetWriter {
    config: S3TargetConfig,
    client: reqwest::Client,
}

impl S3TargetWriter {
    pub async fn connect(config: S3TargetConfig) -> Result<Self> {
        config.validate()?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .danger_accept_invalid_certs(config.tls.danger_accept_invalid_certs)
            .build()
            .map_err(|e| ReplicatorError::fatal(format!("failed to build S3 HTTP client: {e}")))?;
        Ok(Self { config, client })
    }

    /// Build `(url, host_header, canonical_uri)` for a given S3 object key.
    pub fn build_object_url(&self, key: &str) -> (String, String, String) {
        let clean_key = key.trim_start_matches('/');
        if let Some(ep) = self
            .config
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let base = ep.trim_end_matches('/');
            let host = base
                .split("://")
                .nth(1)
                .unwrap_or(base)
                .split('/')
                .next()
                .unwrap_or(base)
                .to_string();
            if self.config.path_style {
                let canonical_uri =
                    format!("/{}/{}", self.config.bucket, encode_s3_path(clean_key));
                let url = format!("{base}{canonical_uri}");
                (url, host, canonical_uri)
            } else {
                let scheme = base.split("://").next().unwrap_or("https");
                let vhost = format!("{}.{}", self.config.bucket, host);
                let canonical_uri = format!("/{}", encode_s3_path(clean_key));
                let url = format!("{scheme}://{vhost}{canonical_uri}");
                (url, vhost, canonical_uri)
            }
        } else if self.config.path_style {
            let host = format!("s3.{}.amazonaws.com", self.config.region);
            let canonical_uri = format!("/{}/{}", self.config.bucket, encode_s3_path(clean_key));
            let url = format!("https://{host}{canonical_uri}");
            (url, host, canonical_uri)
        } else {
            let host = format!(
                "{}.s3.{}.amazonaws.com",
                self.config.bucket, self.config.region
            );
            let canonical_uri = format!("/{}", encode_s3_path(clean_key));
            let url = format!("https://{host}{canonical_uri}");
            (url, host, canonical_uri)
        }
    }

    /// Create an immutable object or verify a byte-identical replay at `s3://<bucket>/<key>` using AWS SigV4 `PutObject`.
    pub async fn put_object(&self, key: &str, body: Vec<u8>, content_type: &str) -> Result<String> {
        let (url, host, canonical_uri) = self.build_object_url(key);
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let payload_hash = hex::encode(Sha256::digest(&body));

        let auth_header = sign_sigv4(
            "PUT",
            &canonical_uri,
            "",
            &host,
            &amz_date,
            &date_stamp,
            &self.config.region,
            &self.config.access_key_id,
            &self.config.secret_access_key,
            self.config.session_token.as_deref(),
            &payload_hash,
        );

        let mut req = self
            .client
            .put(&url)
            .header("If-None-Match", "*")
            .header("Host", &host)
            .header("Content-Type", content_type)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header("Authorization", auth_header);

        if let Some(tok) = &self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }

        let length = body.len();
        let resp =
            req.body(body).send().await.map_err(|e| {
                ReplicatorError::transient(format!("S3 PutObject request failed: {e}"))
            })?;

        let status = resp.status();
        if status == reqwest::StatusCode::PRECONDITION_FAILED {
            // A PUT may have committed before the client lost its response. Never
            // accept a collision on the key alone, or rely on a provider's ETag.
            self.verify_existing(key, length, &payload_hash).await?;
        } else if !matches!(status.as_u16(), 200 | 201 | 204) {
            if status.is_success() {
                return Err(ReplicatorError::checkpoint(format!(
                    "S3 conditional PUT HTTP {status} did not confirm a complete write. Verify the object before resuming",
                )));
            }
            if status.is_server_error() || matches!(status.as_u16(), 409 | 429) {
                return Err(ReplicatorError::transient(format!(
                    "S3 conditional PUT HTTP {status}"
                )));
            }
            return Err(ReplicatorError::fatal(format!(
                "S3 conditional PUT HTTP {status}"
            )));
        }

        Ok(format!(
            "s3://{}/{}",
            self.config.bucket,
            key.trim_start_matches('/')
        ))
    }

    async fn verify_existing(&self, key: &str, length: usize, digest: &str) -> Result<()> {
        let conflict = || {
            ReplicatorError::checkpoint(
            "S3 batch key already exists and its contents could not be verified. Check the destination prefix and checkpoint before resuming",
        )
        };
        let mut response = self.get_response(key).await.map_err(|_| conflict())?;
        if response.status() != reqwest::StatusCode::OK
            || response
                .content_length()
                .is_some_and(|size| size != length as u64)
        {
            return Err(conflict());
        }
        let mut remaining = length;
        let mut hash = Sha256::new();
        while let Some(bytes) = response.chunk().await.map_err(|_| conflict())? {
            remaining = remaining.checked_sub(bytes.len()).ok_or_else(conflict)?;
            hash.update(&bytes);
        }
        if remaining != 0 || hex::encode(hash.finalize()) != digest {
            return Err(conflict());
        }
        Ok(())
    }

    /// Download raw bytes from `s3://<bucket>/<key>` using AWS SigV4 `GetObject`.
    pub async fn get_object(&self, key: &str) -> Result<Vec<u8>> {
        self.get_response(key)
            .await?
            .bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| ReplicatorError::transient(format!("S3 GetObject body read failed: {e}")))
    }

    async fn get_response(&self, key: &str) -> Result<reqwest::Response> {
        let (url, host, canonical_uri) = self.build_object_url(key);
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let empty_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

        let auth_header = sign_sigv4(
            "GET",
            &canonical_uri,
            "",
            &host,
            &amz_date,
            &date_stamp,
            &self.config.region,
            &self.config.access_key_id,
            &self.config.secret_access_key,
            self.config.session_token.as_deref(),
            empty_hash,
        );

        let mut req = self
            .client
            .get(&url)
            .header("Host", &host)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", empty_hash)
            .header("Authorization", auth_header);
        if let Some(tok) = &self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| ReplicatorError::transient(format!("S3 GetObject failed: {e}")))?;
        let status = resp.status();
        if !status.is_success() {
            let err_body = resp.text().await.unwrap_or_default();
            return Err(if status.is_server_error() || status.as_u16() == 429 {
                ReplicatorError::transient(format!("S3 GetObject HTTP {status}: {err_body}"))
            } else {
                ReplicatorError::fatal(format!("S3 GetObject HTTP {status}: {err_body}"))
            });
        }
        Ok(resp)
    }

    /// List object keys in the bucket using AWS SigV4 `ListObjectsV2`.
    pub async fn list_objects(
        &self,
        prefix: Option<&str>,
        start_after: Option<&str>,
    ) -> Result<Vec<String>> {
        self.list_page(prefix, start_after).await.map(|page| page.0)
    }

    pub(super) async fn list_page(
        &self,
        prefix: Option<&str>,
        start_after: Option<&str>,
    ) -> Result<(Vec<String>, bool)> {
        let (base_url, host, canonical_uri) = self.build_object_url("");
        let mut params: Vec<(&str, String)> = vec![("list-type", "2".to_string())];
        if let Some(p) = prefix.map(str::trim).filter(|s| !s.is_empty()) {
            params.push(("prefix", p.to_string()));
        }
        if let Some(sa) = start_after.map(str::trim).filter(|s| !s.is_empty()) {
            params.push(("start-after", sa.to_string()));
        }
        params.sort_by(|a, b| a.0.cmp(b.0));

        let canonical_query = params
            .iter()
            .map(|(k, v)| format!("{k}={}", encode_query_component(v)))
            .collect::<Vec<_>>()
            .join("&");

        let url = format!("{base_url}?{canonical_query}");
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let empty_hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

        let auth_header = sign_sigv4(
            "GET",
            &canonical_uri,
            &canonical_query,
            &host,
            &amz_date,
            &date_stamp,
            &self.config.region,
            &self.config.access_key_id,
            &self.config.secret_access_key,
            self.config.session_token.as_deref(),
            empty_hash,
        );

        let mut req = self
            .client
            .get(&url)
            .header("Host", &host)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", empty_hash)
            .header("Authorization", auth_header);
        if let Some(tok) = &self.config.session_token {
            req = req.header("x-amz-security-token", tok);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| ReplicatorError::transient(format!("S3 ListObjectsV2 failed: {e}")))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| ReplicatorError::transient(format!("S3 listing body: {e}")))?;
        if !status.is_success() {
            return Err(if status.is_server_error() || status.as_u16() == 429 {
                ReplicatorError::transient(format!("S3 ListObjectsV2 HTTP {status}: {body}"))
            } else {
                ReplicatorError::fatal(format!("S3 ListObjectsV2 HTTP {status}: {body}"))
            });
        }

        if !body.contains("</ListBucketResult>") && !body.contains("<ListBucketResult/>") {
            return Err(ReplicatorError::protocol("incomplete S3 listing"));
        }
        Ok((
            parse_list_objects_xml(&body),
            body.contains("<IsTruncated>true</IsTruncated>"),
        ))
    }
}

#[async_trait]
impl TargetWriter for S3TargetWriter {
    fn engine(&self) -> EngineKind {
        EngineKind::S3
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        if batch.records.is_empty() {
            return Ok(BatchApplyOutcome::default());
        }

        let is_parquet = self.config.format.eq_ignore_ascii_case("parquet");
        let mut grouped: BTreeMap<(String, String), Vec<&replicator_core::MappedRecord>> =
            BTreeMap::new();
        let mut upserts = 0usize;
        let mut deletes = 0usize;

        for rec in &batch.records {
            let ns = rec
                .target_entity
                .namespace
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or("default")
                .to_string();
            let tbl = rec.target_entity.name.clone();

            match &rec.op {
                MappedChangeOp::Insert { .. } | MappedChangeOp::Update { .. } => upserts += 1,
                MappedChangeOp::Delete { .. } => deletes += 1,
            }
            grouped.entry((ns, tbl)).or_default().push(rec);
        }

        let base_prefix = self
            .config
            .prefix
            .as_deref()
            .map(|p| p.trim_matches('/'))
            .filter(|p| !p.is_empty());

        for ((ns, tbl), recs) in grouped {
            if is_parquet {
                let key = match base_prefix {
                    Some(p) => format!("{p}/{ns}/{tbl}/batch_{:020}.parquet", batch.batch_seq),
                    None => format!("{ns}/{tbl}/batch_{:020}.parquet", batch.batch_seq),
                };
                let payload =
                    crate::s3::parquet_codec::encode_records_to_parquet(&recs, batch.batch_seq)?;
                self.put_object(&key, payload, "application/vnd.apache.parquet")
                    .await?;
            } else {
                let mut lines = Vec::with_capacity(recs.len());
                for rec in recs {
                    let line_obj = match &rec.op {
                        MappedChangeOp::Insert { after } => {
                            let mut map = canonical_map_to_json(after);
                            map.insert("_cdc_op".to_string(), json!("INSERT"));
                            map.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                            Value::Object(map)
                        }
                        MappedChangeOp::Update { after, .. } => {
                            let mut map = canonical_map_to_json(after);
                            map.insert("_cdc_op".to_string(), json!("UPDATE"));
                            map.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                            Value::Object(map)
                        }
                        MappedChangeOp::Delete { .. } => {
                            let mut map = canonical_map_to_json(&rec.key.fields);
                            map.insert("_cdc_op".to_string(), json!("DELETE"));
                            map.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                            Value::Object(map)
                        }
                    };
                    lines.push(serde_json::to_string(&line_obj)?);
                }
                let key = match base_prefix {
                    Some(p) => format!("{p}/{ns}/{tbl}/batch_{:020}.jsonl", batch.batch_seq),
                    None => format!("{ns}/{tbl}/batch_{:020}.jsonl", batch.batch_seq),
                };
                let payload = format!("{}\n", lines.join("\n")).into_bytes();
                self.put_object(&key, payload, "application/x-ndjson")
                    .await?;
            }
        }

        Ok(BatchApplyOutcome {
            applied_events: batch.records.len(),
            upserts,
            deletes,
        })
    }
}

pub fn canonical_map_to_json(fields: &BTreeMap<String, CanonicalValue>) -> Map<String, Value> {
    let mut out = Map::new();
    for (k, v) in fields {
        out.insert(k.clone(), canonical_to_json(v));
    }
    out
}

pub fn canonical_to_json(val: &CanonicalValue) -> Value {
    match val {
        CanonicalValue::Null => Value::Null,
        CanonicalValue::Bool(b) => json!(b),
        CanonicalValue::Int64(i) => json!(i),
        CanonicalValue::UInt64(u) => json!(u),
        CanonicalValue::Float64(f) => json!(f),
        CanonicalValue::Decimal(s) | CanonicalValue::String(s) | CanonicalValue::Date(s) => {
            json!(s)
        }
        CanonicalValue::TimestampMicros {
            micros_utc,
            tz_offset_secs,
        } => json!({
            "micros_utc": micros_utc,
            "tz_offset_secs": tz_offset_secs,
        }),
        CanonicalValue::Bytes(b) => json!(hex::encode(b)),
        CanonicalValue::Array(arr) => Value::Array(arr.iter().map(canonical_to_json).collect()),
        CanonicalValue::Document(obj) => Value::Object(canonical_map_to_json(obj)),
    }
}

fn encode_s3_path(path: &str) -> String {
    path.split('/')
        .map(|seg| {
            let mut enc = String::with_capacity(seg.len());
            for b in seg.bytes() {
                if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                    enc.push(b as char);
                } else {
                    enc.push_str(&format!("%{:02X}", b));
                }
            }
            enc
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn encode_query_component(s: &str) -> String {
    let mut enc = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            enc.push(b as char);
        } else {
            enc.push_str(&format!("%{:02X}", b));
        }
    }
    enc
}

pub fn parse_list_objects_xml(xml: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Key>") {
        let after = &rest[start + 5..];
        if let Some(end) = after.find("</Key>") {
            keys.push(after[..end].to_string());
            rest = &after[end + 6..];
        } else {
            break;
        }
    }
    keys.sort();
    keys
}

pub fn json_to_canonical_map(obj: &Map<String, Value>) -> BTreeMap<String, CanonicalValue> {
    let mut out = BTreeMap::new();
    for (k, v) in obj {
        out.insert(k.clone(), json_to_canonical(v));
    }
    out
}

pub fn json_to_canonical(val: &Value) -> CanonicalValue {
    match val {
        Value::Null => CanonicalValue::Null,
        Value::Bool(b) => CanonicalValue::Bool(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                CanonicalValue::Int64(i)
            } else if let Some(u) = n.as_u64() {
                CanonicalValue::UInt64(u)
            } else {
                CanonicalValue::Float64(n.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(s) => CanonicalValue::String(s.clone()),
        Value::Array(arr) => CanonicalValue::Array(arr.iter().map(json_to_canonical).collect()),
        Value::Object(obj) => CanonicalValue::Document(json_to_canonical_map(obj)),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn sign_sigv4(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host: &str,
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
    payload_hash: &str,
) -> String {
    let mut canonical_headers =
        format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let mut signed_headers = "host;x-amz-content-sha256;x-amz-date".to_string();
    if let Some(tok) = session_token {
        canonical_headers.push_str(&format!("x-amz-security-token:{tok}\n"));
        signed_headers.push_str(";x-amz-security-token");
    }

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let canonical_req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_req_hash}");

    let k_date = hmac_sha256(
        format!("AWS4{secret_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC can take key of any size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use replicator_core::TlsConfig;

    use super::*;

    #[test]
    fn s3_url_and_sigv4_signature_are_deterministic() {
        let writer = S3TargetWriter {
            config: S3TargetConfig {
                bucket: "defnex-lake".to_string(),
                prefix: Some("cdc".to_string()),
                region: "eu-central-1".to_string(),
                endpoint: Some("http://minio.local:9000".to_string()),
                access_key_id: "AKIAEXAMPLE".to_string(),
                secret_access_key: "SECRETEXAMPLE".to_string(),
                session_token: None,
                path_style: true,
                format: "jsonl".to_string(),
                tls: TlsConfig::default(),
            },
            client: reqwest::Client::new(),
        };

        let (url, host, uri) = writer.build_object_url("cdc/public/orders/batch_0001.jsonl");
        assert_eq!(
            url,
            "http://minio.local:9000/defnex-lake/cdc/public/orders/batch_0001.jsonl"
        );
        assert_eq!(host, "minio.local:9000");
        assert_eq!(uri, "/defnex-lake/cdc/public/orders/batch_0001.jsonl");

        let auth = sign_sigv4(
            "PUT",
            &uri,
            "",
            &host,
            "20261215T100000Z",
            "20261215",
            "eu-central-1",
            "AKIAEXAMPLE",
            "SECRETEXAMPLE",
            None,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        );
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20261215/eu-central-1/s3/aws4_request"
        ));
        assert!(auth.ends_with(
            "Signature=96bbffab223001c3d910bbb4cb61afe6105e952a436d7889619569fcb5818694"
        ));
    }
    #[tokio::test]
    async fn conditional_put_checks_stored_bytes_after_a_lost_response() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = serde_json::from_value(serde_json::json!({
            "bucket":"test", "endpoint":format!("http://{}",listener.local_addr().unwrap()),
            "access_key_id":"fixture", "secret_access_key":"fixture", "format":"jsonl"
        }))
        .unwrap();
        let writer = S3TargetWriter::connect(config).await.unwrap();
        let server = tokio::spawn(async move {
            for (i, (method, status, body)) in [
                ("PUT", 0, ""),
                ("PUT", 412, ""),
                ("GET", 200, "original"),
                ("PUT", 412, ""),
                ("GET", 200, "original"),
                ("PUT", 412, ""),
                ("GET", 403, ""),
                ("PUT", 412, ""),
                ("GET", 206, "original"),
                ("PUT", 412, ""),
                ("GET", 200, "original-large"),
                ("PUT", 202, ""),
                ("PUT", 206, ""),
                ("PUT", 409, ""),
                ("PUT", 200, ""),
            ]
            .into_iter()
            .enumerate()
            {
                let (sock, _) = listener.accept().await.unwrap();
                let mut sock = BufReader::new(sock);
                let mut header = String::new();
                while !header.ends_with("\r\n\r\n") {
                    assert_ne!(sock.read_line(&mut header).await.unwrap(), 0);
                }
                let header = header.to_ascii_lowercase();
                assert!(header.starts_with(&format!("{} /test/part ", method.to_lowercase())));
                if method == "PUT" {
                    assert!(header.contains("\r\nif-none-match: *\r\n"));
                    let mut payload = [0; 8];
                    sock.read_exact(&mut payload).await.unwrap();
                    assert_eq!(&payload, if i == 3 { b"modified" } else { b"original" });
                }
                if status == 0 {
                    continue;
                }
                let reply=format!("HTTP/1.1 {status} Test\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len());
                sock.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        use replicator_core::ErrorKind;
        let put = || writer.put_object("part", b"original".to_vec(), "application/octet-stream");
        assert_eq!(put().await.unwrap_err().kind(), ErrorKind::Transient);
        assert_eq!(put().await.unwrap(), "s3://test/part");
        let changed = writer
            .put_object("part", b"modified".to_vec(), "application/octet-stream")
            .await;
        assert_eq!(changed.unwrap_err().kind(), ErrorKind::Checkpoint);
        for _ in 0..5 {
            assert_eq!(put().await.unwrap_err().kind(), ErrorKind::Checkpoint);
        }
        assert_eq!(put().await.unwrap_err().kind(), ErrorKind::Transient);
        assert!(put().await.is_ok());
        server.await.unwrap();
    }
}
