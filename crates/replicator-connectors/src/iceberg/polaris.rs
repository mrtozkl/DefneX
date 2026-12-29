use replicator_core::{PolarisCatalogConfig, ReplicatorError, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::RwLock;

/// Async client for Apache Polaris / Iceberg REST Catalog (`/v1/...`).
pub struct PolarisCatalogClient {
    config: PolarisCatalogConfig,
    client: reqwest::Client,
    token: RwLock<Option<String>>,
}

#[derive(Debug, Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergField {
    pub id: u32,
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
    pub required: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergTableInfo {
    pub location: Option<String>,
    pub current_snapshot_id: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct IcebergSnapshotMeta {
    pub snapshot_id: i64,
    pub manifest_list: Option<String>,
}

impl PolarisCatalogClient {
    pub fn new(config: PolarisCatalogConfig, danger_accept_invalid_certs: bool) -> Result<Self> {
        config.validate()?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .danger_accept_invalid_certs(danger_accept_invalid_certs)
            .build()
            .map_err(|e| {
                ReplicatorError::fatal(format!("failed to build Polaris HTTP client: {e}"))
            })?;
        let initial_token = config.bearer_token.clone();
        Ok(Self {
            config,
            client,
            token: RwLock::new(initial_token),
        })
    }

    fn base_url(&self) -> String {
        self.config.catalog_uri.trim_end_matches('/').to_string()
    }

    fn catalog_prefix(&self) -> String {
        self.config
            .prefix
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&self.config.warehouse)
            .trim_matches('/')
            .to_string()
    }

    /// Authenticate via OAuth2 `client_credentials` (or return configured bearer token).
    pub async fn authenticate(&self) -> Result<String> {
        if let Some(tok) = self.token.read().await.as_ref() {
            return Ok(tok.clone());
        }

        let client_id = self.config.client_id.as_deref().ok_or_else(|| {
            ReplicatorError::config("polaris client_id is missing for OAuth2 authentication")
        })?;
        let client_secret = self.config.client_secret.as_deref().ok_or_else(|| {
            ReplicatorError::config("polaris client_secret is missing for OAuth2 authentication")
        })?;

        let token_url = self
            .config
            .oauth_token_url
            .clone()
            .unwrap_or_else(|| format!("{}/v1/oauth/tokens", self.base_url()));

        let resp = self
            .client
            .post(&token_url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", client_id),
                ("client_secret", client_secret),
                ("scope", self.config.scope.as_str()),
            ])
            .send()
            .await
            .map_err(|e| {
                ReplicatorError::transient(format!("Polaris OAuth2 request failed: {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ReplicatorError::fatal(format!(
                "Polaris OAuth2 failed HTTP {status}: {body}"
            )));
        }

        let parsed: OAuthTokenResponse = resp
            .json()
            .await
            .map_err(|e| ReplicatorError::fatal(format!("invalid Polaris OAuth2 response: {e}")))?;
        *self.token.write().await = Some(parsed.access_token.clone());
        Ok(parsed.access_token)
    }

    pub async fn ensure_namespace(&self, namespace: &str) -> Result<()> {
        let token = self.authenticate().await?;
        let url = format!(
            "{}/v1/{}/namespaces/{}",
            self.base_url(),
            self.catalog_prefix(),
            namespace
        );
        let check = self
            .client
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| {
                ReplicatorError::transient(format!("Polaris namespace check failed: {e}"))
            })?;

        if check.status().is_success() {
            return Ok(());
        }
        if check.status().as_u16() != 404 {
            let status = check.status();
            let body = check.text().await.unwrap_or_default();
            return Err(ReplicatorError::fatal(format!(
                "Polaris namespace check HTTP {status}: {body}"
            )));
        }

        let create_url = format!(
            "{}/v1/{}/namespaces",
            self.base_url(),
            self.catalog_prefix()
        );
        let resp = self
            .client
            .post(&create_url)
            .bearer_auth(&token)
            .json(&json!({
                "namespace": [namespace],
                "properties": {}
            }))
            .send()
            .await
            .map_err(|e| {
                ReplicatorError::transient(format!("Polaris create namespace failed: {e}"))
            })?;

        if !resp.status().is_success() && resp.status().as_u16() != 409 {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ReplicatorError::fatal(format!(
                "Polaris create namespace HTTP {status}: {body}"
            )));
        }
        Ok(())
    }

    pub async fn load_or_create_table(
        &self,
        namespace: &str,
        table: &str,
        fields: &[IcebergField],
        auto_create: bool,
    ) -> Result<IcebergTableInfo> {
        let token = self.authenticate().await?;
        let url = format!(
            "{}/v1/{}/namespaces/{}/tables/{}",
            self.base_url(),
            self.catalog_prefix(),
            namespace,
            table
        );

        let resp = self
            .client
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| ReplicatorError::transient(format!("Polaris loadTable failed: {e}")))?;

        if resp.status().is_success() {
            let body: Value = resp.json().await.map_err(|e| {
                ReplicatorError::fatal(format!("invalid Polaris loadTable JSON: {e}"))
            })?;
            return Ok(extract_table_info(&body));
        }

        if resp.status().as_u16() != 404 || !auto_create {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ReplicatorError::fatal(format!(
                "Polaris loadTable HTTP {status}: {body}"
            )));
        }

        self.ensure_namespace(namespace).await?;

        let create_url = format!(
            "{}/v1/{}/namespaces/{}/tables",
            self.base_url(),
            self.catalog_prefix(),
            namespace
        );
        let payload = build_create_table_request(table, fields);
        let create_resp = self
            .client
            .post(&create_url)
            .bearer_auth(&token)
            .json(&payload)
            .send()
            .await
            .map_err(|e| ReplicatorError::transient(format!("Polaris createTable failed: {e}")))?;

        if !create_resp.status().is_success() {
            let status = create_resp.status();
            let body = create_resp.text().await.unwrap_or_default();
            return Err(ReplicatorError::fatal(format!(
                "Polaris createTable HTTP {status}: {body}"
            )));
        }

        let body: Value = create_resp.json().await.map_err(|e| {
            ReplicatorError::fatal(format!("invalid Polaris createTable JSON: {e}"))
        })?;
        Ok(extract_table_info(&body))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_snapshot(
        &self,
        namespace: &str,
        table: &str,
        snapshot_id: i64,
        parent_snapshot_id: Option<i64>,
        manifest_list_uri: &str,
        added_records: usize,
        timestamp_ms: i64,
    ) -> Result<()> {
        let token = self.authenticate().await?;
        let url = format!(
            "{}/v1/{}/namespaces/{}/tables/{}",
            self.base_url(),
            self.catalog_prefix(),
            namespace,
            table
        );

        let payload = build_commit_table_request(
            snapshot_id,
            parent_snapshot_id,
            manifest_list_uri,
            added_records,
            timestamp_ms,
        );

        let resp = self
            .client
            .post(&url)
            .bearer_auth(&token)
            .json(&payload)
            .send()
            .await
            .map_err(|_| {
                ReplicatorError::checkpoint(
                    "Polaris commit outcome unknown. Check the catalog before resuming",
                )
            })?;

        // An accepted request alone does not confirm the snapshot was committed.
        if resp.status() != reqwest::StatusCode::OK {
            return Err(ReplicatorError::checkpoint(format!(
                "Polaris commit HTTP {}. Review the table snapshot before resuming",
                resp.status()
            )));
        }

        Ok(())
    }

    /// Load ordered snapshot metadata for a table from Polaris REST Catalog.
    pub async fn load_table_snapshots(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<Vec<IcebergSnapshotMeta>> {
        let token = self.authenticate().await?;
        let url = format!(
            "{}/v1/{}/namespaces/{}/tables/{}",
            self.base_url(),
            self.catalog_prefix(),
            namespace,
            table
        );
        let resp = self
            .client
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|e| ReplicatorError::transient(format!("Polaris loadTable failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(if status.is_server_error() || status.as_u16() == 429 {
                ReplicatorError::transient(format!("Polaris loadTable HTTP {status}: {body}"))
            } else {
                ReplicatorError::fatal(format!("Polaris loadTable HTTP {status}: {body}"))
            });
        }

        let body: Value = resp
            .json()
            .await
            .map_err(|e| ReplicatorError::fatal(format!("invalid Polaris loadTable JSON: {e}")))?;

        let mut snapshots = Vec::new();
        if let Some(arr) = body
            .get("metadata")
            .and_then(|m| m.get("snapshots"))
            .and_then(|s| s.as_array())
        {
            for item in arr {
                if let Some(id) = item.get("snapshot-id").and_then(|v| v.as_i64()) {
                    let manifest_list = item
                        .get("manifest-list")
                        .and_then(|v| v.as_str())
                        .map(String::from);
                    snapshots.push(IcebergSnapshotMeta {
                        snapshot_id: id,
                        manifest_list,
                    });
                }
            }
        } else if let Some(cur) = body
            .get("metadata")
            .and_then(|m| m.get("current-snapshot-id"))
            .and_then(|v| v.as_i64())
        {
            snapshots.push(IcebergSnapshotMeta {
                snapshot_id: cur,
                manifest_list: None,
            });
        }
        Ok(snapshots)
    }
}

pub fn build_create_table_request(table: &str, fields: &[IcebergField]) -> Value {
    json!({
        "name": table,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": fields,
        },
        "properties": {
            "write.format.default": "parquet",
            "created-by": "defnex-cdc"
        }
    })
}

pub fn build_commit_table_request(
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    manifest_list_uri: &str,
    added_records: usize,
    timestamp_ms: i64,
) -> Value {
    // Polaris reports -1 for an empty table. Require that the branch is
    // still absent on the first commit, so a concurrent creator cannot be lost.
    let parent_snapshot_id = parent_snapshot_id.filter(|id| *id != -1);
    let requirements = [json!({
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": parent_snapshot_id,
    })];

    let mut snapshot = json!({
        "snapshot-id": snapshot_id,
        "timestamp-ms": timestamp_ms,
        "summary": {
            "operation": "append",
            "added-records": added_records.to_string(),
            "engine": "defnex-cdc"
        },
        "manifest-list": manifest_list_uri,
    });
    if let Some(parent_id) = parent_snapshot_id {
        snapshot["parent-snapshot-id"] = json!(parent_id);
    }

    json!({
        "requirements": requirements,
        "updates": [
            {
                "action": "add-snapshot",
                "snapshot": snapshot,
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "type": "branch",
                "snapshot-id": snapshot_id,
            }
        ]
    })
}

fn extract_table_info(body: &Value) -> IcebergTableInfo {
    let location = body
        .get("metadata")
        .and_then(|m| m.get("location"))
        .and_then(|v| v.as_str())
        .map(String::from);
    let current_snapshot_id = body
        .get("metadata")
        .and_then(|m| m.get("current-snapshot-id"))
        .and_then(|v| v.as_i64())
        .filter(|id| *id != -1);
    IcebergTableInfo {
        location,
        current_snapshot_id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_snapshot_requires_an_absent_main_reference() {
        for initial in [json!(-1), Value::Null] {
            let info = extract_table_info(&json!({"metadata":{"current-snapshot-id": initial}}));
            assert_eq!(info.current_snapshot_id, None);
            let commit = build_commit_table_request(12, info.current_snapshot_id, "s3://b/m", 1, 1);
            assert_eq!(
                commit["requirements"],
                json!([{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":null}])
            );
            assert!(commit["updates"][0]["snapshot"]
                .get("parent-snapshot-id")
                .is_none());
        }
    }

    #[test]
    fn polaris_create_and_commit_payloads_follow_iceberg_rest_spec() {
        let fields = vec![
            IcebergField {
                id: 1,
                name: "id".to_string(),
                field_type: "long".to_string(),
                required: true,
            },
            IcebergField {
                id: 2,
                name: "_cdc_op".to_string(),
                field_type: "string".to_string(),
                required: true,
            },
        ];
        let create = build_create_table_request("orders", &fields);
        assert_eq!(create["name"], "orders");
        assert_eq!(create["schema"]["fields"][0]["name"], "id");

        let commit = build_commit_table_request(
            1002,
            Some(1001),
            "s3://lake/orders/metadata/snap-1002.avro",
            500,
            1_700_000_000_000,
        );
        assert_eq!(commit["requirements"][0]["snapshot-id"], 1001);
        assert_eq!(commit["updates"][0]["action"], "add-snapshot");
        assert_eq!(commit["updates"][1]["action"], "set-snapshot-ref");
        assert_eq!(commit["updates"][1]["snapshot-id"], 1002);
    }
}
