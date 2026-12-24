use std::collections::BTreeMap;

use crate::config::{PipelineConfig, SourceConfig, TargetConfig};
use crate::error::{ReplicatorError, Result};

/// Placeholder value used when returning masked credentials to UI/API callers.
pub const MASKED_SECRET: &str = "********";

/// Resolve `${VAR}`, `${VAR:-default}`, and `${file:/path}` placeholders in a string.
pub fn resolve_placeholders(
    input: &str,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<String> {
    if !input.contains("${") {
        return Ok(input.to_string());
    }

    let mut out = String::with_capacity(input.len());
    let mut rest = input;

    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + 2..];
        let Some(end) = after_open.find('}') else {
            return Err(ReplicatorError::config(format!(
                "unclosed placeholder in value: '{input}'"
            )));
        };

        let expr = &after_open[..end];
        let resolved = if let Some(file_path) = expr.strip_prefix("file:") {
            let trimmed = file_path.trim();
            let content = std::fs::read_to_string(trimmed).map_err(|e| {
                ReplicatorError::config(format!("failed to read secret file '{trimmed}': {e}"))
            })?;
            content.trim_end_matches(['\r', '\n']).to_string()
        } else if let Some((var_name, default_val)) = expr.split_once(":-") {
            let var_name = var_name.trim();
            match lookup(var_name) {
                Some(v) if !v.is_empty() => v,
                _ => default_val.to_string(),
            }
        } else {
            let var_name = expr.trim();
            lookup(var_name).ok_or_else(|| {
                ReplicatorError::config(format!(
                    "missing secret or environment variable '{var_name}'"
                ))
            })?
        };

        out.push_str(&resolved);
        rest = &after_open[end + 1..];
    }

    out.push_str(rest);
    Ok(out)
}

fn resolve_opt(field: &mut Option<String>, lookup: &dyn Fn(&str) -> Option<String>) -> Result<()> {
    if let Some(val) = field.as_mut() {
        *val = resolve_placeholders(val, lookup)?;
    }
    Ok(())
}

fn resolve_str(field: &mut String, lookup: &dyn Fn(&str) -> Option<String>) -> Result<()> {
    *field = resolve_placeholders(field, lookup)?;
    Ok(())
}

impl PipelineConfig {
    /// Resolve `${VAR}` / `${file:...}` secret placeholders using a custom lookup function.
    pub fn resolve_secrets_with(&mut self, lookup: &dyn Fn(&str) -> Option<String>) -> Result<()> {
        match &mut self.source {
            SourceConfig::Postgres(c) => {
                resolve_opt(&mut c.connection_string, lookup)?;
                resolve_opt(&mut c.username, lookup)?;
                resolve_opt(&mut c.password, lookup)?;
            }
            SourceConfig::MongoDb(c) => {
                resolve_str(&mut c.uri, lookup)?;
            }
            SourceConfig::Mssql(c) => {
                resolve_str(&mut c.username, lookup)?;
                resolve_str(&mut c.password, lookup)?;
            }
            SourceConfig::Oracle(c) => {
                resolve_str(&mut c.username, lookup)?;
                resolve_str(&mut c.password, lookup)?;
            }
            SourceConfig::Couchbase(c) => {
                resolve_str(&mut c.username, lookup)?;
                resolve_str(&mut c.password, lookup)?;
            }
            SourceConfig::S3(c) => {
                resolve_str(&mut c.access_key_id, lookup)?;
                resolve_str(&mut c.secret_access_key, lookup)?;
                resolve_opt(&mut c.session_token, lookup)?;
            }
            SourceConfig::Iceberg(c) => {
                resolve_opt(&mut c.catalog.client_id, lookup)?;
                resolve_opt(&mut c.catalog.client_secret, lookup)?;
                resolve_opt(&mut c.catalog.bearer_token, lookup)?;
                resolve_str(&mut c.s3.access_key_id, lookup)?;
                resolve_str(&mut c.s3.secret_access_key, lookup)?;
                resolve_opt(&mut c.s3.session_token, lookup)?;
            }
            SourceConfig::Kafka(c) => {
                resolve_opt(&mut c.sasl_username, lookup)?;
                resolve_opt(&mut c.sasl_password, lookup)?;
            }
        }

        match &mut self.target {
            TargetConfig::Postgres(c) => {
                resolve_opt(&mut c.connection_string, lookup)?;
                resolve_opt(&mut c.username, lookup)?;
                resolve_opt(&mut c.password, lookup)?;
            }
            TargetConfig::MongoDb(c) => {
                resolve_str(&mut c.uri, lookup)?;
            }
            TargetConfig::Mssql(c) => {
                resolve_str(&mut c.username, lookup)?;
                resolve_str(&mut c.password, lookup)?;
            }
            TargetConfig::Oracle(c) => {
                resolve_str(&mut c.username, lookup)?;
                resolve_str(&mut c.password, lookup)?;
            }
            TargetConfig::Couchbase(c) => {
                resolve_str(&mut c.username, lookup)?;
                resolve_str(&mut c.password, lookup)?;
            }
            TargetConfig::S3(c) => {
                resolve_str(&mut c.access_key_id, lookup)?;
                resolve_str(&mut c.secret_access_key, lookup)?;
                resolve_opt(&mut c.session_token, lookup)?;
            }
            TargetConfig::Iceberg(c) => {
                resolve_opt(&mut c.catalog.client_id, lookup)?;
                resolve_opt(&mut c.catalog.client_secret, lookup)?;
                resolve_opt(&mut c.catalog.bearer_token, lookup)?;
                resolve_str(&mut c.s3.access_key_id, lookup)?;
                resolve_str(&mut c.s3.secret_access_key, lookup)?;
                resolve_opt(&mut c.s3.session_token, lookup)?;
            }
            TargetConfig::Kafka(c) => {
                resolve_opt(&mut c.sasl_username, lookup)?;
                resolve_opt(&mut c.sasl_password, lookup)?;
            }
        }

        Ok(())
    }

    /// Resolve `${VAR}` / `${file:...}` secret placeholders from process environment variables.
    pub fn resolve_secrets(&mut self) -> Result<()> {
        self.resolve_secrets_with(&|name| std::env::var(name).ok())
    }

    /// Return a copy of this configuration with all sensitive credentials masked.
    pub fn masked(&self) -> Self {
        let mut copy = self.clone();
        match &mut copy.source {
            SourceConfig::Postgres(c) => {
                if c.password.as_ref().is_some_and(|p| !p.is_empty()) {
                    c.password = Some(MASKED_SECRET.to_string());
                }
                if let Some(cs) = c.connection_string.as_mut() {
                    *cs = mask_uri_or_kv_password(cs);
                }
            }
            SourceConfig::MongoDb(c) => {
                c.uri = mask_uri_or_kv_password(&c.uri);
            }
            SourceConfig::Mssql(c) => {
                if !c.password.is_empty() {
                    c.password = MASKED_SECRET.to_string();
                }
            }
            SourceConfig::Oracle(c) => {
                if !c.password.is_empty() {
                    c.password = MASKED_SECRET.to_string();
                }
            }
            SourceConfig::Couchbase(c) => {
                if !c.password.is_empty() {
                    c.password = MASKED_SECRET.to_string();
                }
            }
            SourceConfig::S3(c) => {
                if !c.secret_access_key.is_empty() {
                    c.secret_access_key = MASKED_SECRET.to_string();
                }
                if c.session_token.as_ref().is_some_and(|t| !t.is_empty()) {
                    c.session_token = Some(MASKED_SECRET.to_string());
                }
            }
            SourceConfig::Iceberg(c) => {
                if c.catalog
                    .client_secret
                    .as_ref()
                    .is_some_and(|s| !s.is_empty())
                {
                    c.catalog.client_secret = Some(MASKED_SECRET.to_string());
                }
                if c.catalog
                    .bearer_token
                    .as_ref()
                    .is_some_and(|s| !s.is_empty())
                {
                    c.catalog.bearer_token = Some(MASKED_SECRET.to_string());
                }
                if !c.s3.secret_access_key.is_empty() {
                    c.s3.secret_access_key = MASKED_SECRET.to_string();
                }
            }
            SourceConfig::Kafka(c) => {
                if c.sasl_password.as_ref().is_some_and(|p| !p.is_empty()) {
                    c.sasl_password = Some(MASKED_SECRET.to_string());
                }
            }
        }

        match &mut copy.target {
            TargetConfig::Postgres(c) => {
                if c.password.as_ref().is_some_and(|p| !p.is_empty()) {
                    c.password = Some(MASKED_SECRET.to_string());
                }
                if let Some(cs) = c.connection_string.as_mut() {
                    *cs = mask_uri_or_kv_password(cs);
                }
            }
            TargetConfig::MongoDb(c) => {
                c.uri = mask_uri_or_kv_password(&c.uri);
            }
            TargetConfig::Mssql(c) => {
                if !c.password.is_empty() {
                    c.password = MASKED_SECRET.to_string();
                }
            }
            TargetConfig::Oracle(c) => {
                if !c.password.is_empty() {
                    c.password = MASKED_SECRET.to_string();
                }
            }
            TargetConfig::Couchbase(c) => {
                if !c.password.is_empty() {
                    c.password = MASKED_SECRET.to_string();
                }
            }
            TargetConfig::S3(c) => {
                if !c.secret_access_key.is_empty() {
                    c.secret_access_key = MASKED_SECRET.to_string();
                }
                if c.session_token.as_ref().is_some_and(|t| !t.is_empty()) {
                    c.session_token = Some(MASKED_SECRET.to_string());
                }
            }
            TargetConfig::Iceberg(c) => {
                if c.catalog
                    .client_secret
                    .as_ref()
                    .is_some_and(|s| !s.is_empty())
                {
                    c.catalog.client_secret = Some(MASKED_SECRET.to_string());
                }
                if c.catalog
                    .bearer_token
                    .as_ref()
                    .is_some_and(|s| !s.is_empty())
                {
                    c.catalog.bearer_token = Some(MASKED_SECRET.to_string());
                }
                if !c.s3.secret_access_key.is_empty() {
                    c.s3.secret_access_key = MASKED_SECRET.to_string();
                }
            }
            TargetConfig::Kafka(c) => {
                if c.sasl_password.as_ref().is_some_and(|p| !p.is_empty()) {
                    c.sasl_password = Some(MASKED_SECRET.to_string());
                }
            }
        }
        copy
    }

    /// Preserve existing secrets when an incoming UI payload leaves password fields masked.
    pub fn merge_masked_secrets(&mut self, existing: &Self) {
        match (&mut self.source, &existing.source) {
            (SourceConfig::Postgres(new), SourceConfig::Postgres(old)) => {
                if new.password.as_deref() == Some(MASKED_SECRET) {
                    new.password = old.password.clone();
                }
                if new
                    .connection_string
                    .as_deref()
                    .is_some_and(|s| s.contains(MASKED_SECRET))
                {
                    new.connection_string = old.connection_string.clone();
                }
            }
            (SourceConfig::MongoDb(new), SourceConfig::MongoDb(old)) => {
                if new.uri.contains(MASKED_SECRET) {
                    new.uri = old.uri.clone();
                }
            }
            (SourceConfig::Mssql(new), SourceConfig::Mssql(old)) => {
                if new.password == MASKED_SECRET {
                    new.password = old.password.clone();
                }
            }
            (SourceConfig::Oracle(new), SourceConfig::Oracle(old)) => {
                if new.password == MASKED_SECRET {
                    new.password = old.password.clone();
                }
            }
            (SourceConfig::Couchbase(new), SourceConfig::Couchbase(old))
                if new.password == MASKED_SECRET =>
            {
                new.password = old.password.clone();
            }
            (SourceConfig::S3(new), SourceConfig::S3(old)) => {
                if new.secret_access_key == MASKED_SECRET {
                    new.secret_access_key = old.secret_access_key.clone();
                }
                if new.session_token.as_deref() == Some(MASKED_SECRET) {
                    new.session_token = old.session_token.clone();
                }
            }
            (SourceConfig::Iceberg(new), SourceConfig::Iceberg(old)) => {
                if new.catalog.client_secret.as_deref() == Some(MASKED_SECRET) {
                    new.catalog.client_secret = old.catalog.client_secret.clone();
                }
                if new.catalog.bearer_token.as_deref() == Some(MASKED_SECRET) {
                    new.catalog.bearer_token = old.catalog.bearer_token.clone();
                }
                if new.s3.secret_access_key == MASKED_SECRET {
                    new.s3.secret_access_key = old.s3.secret_access_key.clone();
                }
            }
            (SourceConfig::Kafka(new), SourceConfig::Kafka(old))
                if new.sasl_password.as_deref() == Some(MASKED_SECRET) =>
            {
                new.sasl_password = old.sasl_password.clone();
            }
            _ => {}
        }

        match (&mut self.target, &existing.target) {
            (TargetConfig::Postgres(new), TargetConfig::Postgres(old)) => {
                if new.password.as_deref() == Some(MASKED_SECRET) {
                    new.password = old.password.clone();
                }
                if new
                    .connection_string
                    .as_deref()
                    .is_some_and(|s| s.contains(MASKED_SECRET))
                {
                    new.connection_string = old.connection_string.clone();
                }
            }
            (TargetConfig::MongoDb(new), TargetConfig::MongoDb(old)) => {
                if new.uri.contains(MASKED_SECRET) {
                    new.uri = old.uri.clone();
                }
            }
            (TargetConfig::Mssql(new), TargetConfig::Mssql(old)) => {
                if new.password == MASKED_SECRET {
                    new.password = old.password.clone();
                }
            }
            (TargetConfig::Oracle(new), TargetConfig::Oracle(old)) => {
                if new.password == MASKED_SECRET {
                    new.password = old.password.clone();
                }
            }
            (TargetConfig::Couchbase(new), TargetConfig::Couchbase(old))
                if new.password == MASKED_SECRET =>
            {
                new.password = old.password.clone();
            }
            (TargetConfig::S3(new), TargetConfig::S3(old)) => {
                if new.secret_access_key == MASKED_SECRET {
                    new.secret_access_key = old.secret_access_key.clone();
                }
                if new.session_token.as_deref() == Some(MASKED_SECRET) {
                    new.session_token = old.session_token.clone();
                }
            }
            (TargetConfig::Iceberg(new), TargetConfig::Iceberg(old)) => {
                if new.catalog.client_secret.as_deref() == Some(MASKED_SECRET) {
                    new.catalog.client_secret = old.catalog.client_secret.clone();
                }
                if new.catalog.bearer_token.as_deref() == Some(MASKED_SECRET) {
                    new.catalog.bearer_token = old.catalog.bearer_token.clone();
                }
                if new.s3.secret_access_key == MASKED_SECRET {
                    new.s3.secret_access_key = old.s3.secret_access_key.clone();
                }
            }
            (TargetConfig::Kafka(new), TargetConfig::Kafka(old))
                if new.sasl_password.as_deref() == Some(MASKED_SECRET) =>
            {
                new.sasl_password = old.sasl_password.clone();
            }
            _ => {}
        }
    }

    /// Separate sensitive credentials into a key-value secret map and replace them in the
    /// returned `PipelineConfig` with `${DEFNEX_...}` placeholders suitable for a ConfigMap.
    pub fn split_secrets(&self) -> (Self, BTreeMap<String, String>) {
        let mut sanitized = self.clone();
        let mut secrets = BTreeMap::new();

        match &mut sanitized.source {
            SourceConfig::Postgres(c) => {
                if let Some(pw) = c.password.take().filter(|p| !p.is_empty()) {
                    if !is_placeholder(&pw) {
                        secrets.insert("DEFNEX_SOURCE_PASSWORD".to_string(), pw);
                    }
                    c.password = Some("${DEFNEX_SOURCE_PASSWORD}".to_string());
                }
                if let Some(cs) = c.connection_string.as_mut() {
                    if !cs.is_empty() && !is_placeholder(cs) && has_embedded_password(cs) {
                        secrets.insert("DEFNEX_SOURCE_CONNECTION_STRING".to_string(), cs.clone());
                        *cs = "${DEFNEX_SOURCE_CONNECTION_STRING}".to_string();
                    }
                }
            }
            SourceConfig::MongoDb(c) => {
                if !c.uri.is_empty() && !is_placeholder(&c.uri) {
                    secrets.insert("DEFNEX_SOURCE_URI".to_string(), c.uri.clone());
                    c.uri = "${DEFNEX_SOURCE_URI}".to_string();
                }
            }
            SourceConfig::Mssql(c) => {
                if !c.password.is_empty() && !is_placeholder(&c.password) {
                    secrets.insert("DEFNEX_SOURCE_PASSWORD".to_string(), c.password.clone());
                    c.password = "${DEFNEX_SOURCE_PASSWORD}".to_string();
                }
            }
            SourceConfig::Oracle(c) => {
                if !c.password.is_empty() && !is_placeholder(&c.password) {
                    secrets.insert("DEFNEX_SOURCE_PASSWORD".to_string(), c.password.clone());
                    c.password = "${DEFNEX_SOURCE_PASSWORD}".to_string();
                }
            }
            SourceConfig::Couchbase(c) => {
                if !c.password.is_empty() && !is_placeholder(&c.password) {
                    secrets.insert("DEFNEX_SOURCE_PASSWORD".to_string(), c.password.clone());
                    c.password = "${DEFNEX_SOURCE_PASSWORD}".to_string();
                }
            }
            SourceConfig::S3(c) => {
                if !c.access_key_id.is_empty() && !is_placeholder(&c.access_key_id) {
                    secrets.insert(
                        "DEFNEX_SOURCE_S3_ACCESS_KEY".to_string(),
                        c.access_key_id.clone(),
                    );
                    c.access_key_id = "${DEFNEX_SOURCE_S3_ACCESS_KEY}".to_string();
                }
                if !c.secret_access_key.is_empty() && !is_placeholder(&c.secret_access_key) {
                    secrets.insert(
                        "DEFNEX_SOURCE_S3_SECRET_KEY".to_string(),
                        c.secret_access_key.clone(),
                    );
                    c.secret_access_key = "${DEFNEX_SOURCE_S3_SECRET_KEY}".to_string();
                }
            }
            SourceConfig::Iceberg(c) => {
                if let Some(cs) = c.catalog.client_secret.take().filter(|s| !s.is_empty()) {
                    if !is_placeholder(&cs) {
                        secrets.insert("DEFNEX_SOURCE_POLARIS_CLIENT_SECRET".to_string(), cs);
                    }
                    c.catalog.client_secret =
                        Some("${DEFNEX_SOURCE_POLARIS_CLIENT_SECRET}".to_string());
                }
                if let Some(bt) = c.catalog.bearer_token.take().filter(|s| !s.is_empty()) {
                    if !is_placeholder(&bt) {
                        secrets.insert("DEFNEX_SOURCE_POLARIS_TOKEN".to_string(), bt);
                    }
                    c.catalog.bearer_token = Some("${DEFNEX_SOURCE_POLARIS_TOKEN}".to_string());
                }
                if !c.s3.access_key_id.is_empty() && !is_placeholder(&c.s3.access_key_id) {
                    secrets.insert(
                        "DEFNEX_SOURCE_S3_ACCESS_KEY".to_string(),
                        c.s3.access_key_id.clone(),
                    );
                    c.s3.access_key_id = "${DEFNEX_SOURCE_S3_ACCESS_KEY}".to_string();
                }
                if !c.s3.secret_access_key.is_empty() && !is_placeholder(&c.s3.secret_access_key) {
                    secrets.insert(
                        "DEFNEX_SOURCE_S3_SECRET_KEY".to_string(),
                        c.s3.secret_access_key.clone(),
                    );
                    c.s3.secret_access_key = "${DEFNEX_SOURCE_S3_SECRET_KEY}".to_string();
                }
            }
            SourceConfig::Kafka(c) => {
                if let Some(pw) = c.sasl_password.take().filter(|p| !p.is_empty()) {
                    if !is_placeholder(&pw) {
                        secrets.insert("DEFNEX_SOURCE_PASSWORD".to_string(), pw);
                    }
                    c.sasl_password = Some("${DEFNEX_SOURCE_PASSWORD}".to_string());
                }
            }
        }

        match &mut sanitized.target {
            TargetConfig::Postgres(c) => {
                if let Some(pw) = c.password.take().filter(|p| !p.is_empty()) {
                    if !is_placeholder(&pw) {
                        secrets.insert("DEFNEX_TARGET_PASSWORD".to_string(), pw);
                    }
                    c.password = Some("${DEFNEX_TARGET_PASSWORD}".to_string());
                }
                if let Some(cs) = c.connection_string.as_mut() {
                    if !cs.is_empty() && !is_placeholder(cs) && has_embedded_password(cs) {
                        secrets.insert("DEFNEX_TARGET_CONNECTION_STRING".to_string(), cs.clone());
                        *cs = "${DEFNEX_TARGET_CONNECTION_STRING}".to_string();
                    }
                }
            }
            TargetConfig::MongoDb(c) => {
                if !c.uri.is_empty() && !is_placeholder(&c.uri) {
                    secrets.insert("DEFNEX_TARGET_URI".to_string(), c.uri.clone());
                    c.uri = "${DEFNEX_TARGET_URI}".to_string();
                }
            }
            TargetConfig::Mssql(c) => {
                if !c.password.is_empty() && !is_placeholder(&c.password) {
                    secrets.insert("DEFNEX_TARGET_PASSWORD".to_string(), c.password.clone());
                    c.password = "${DEFNEX_TARGET_PASSWORD}".to_string();
                }
            }
            TargetConfig::Oracle(c) => {
                if !c.password.is_empty() && !is_placeholder(&c.password) {
                    secrets.insert("DEFNEX_TARGET_PASSWORD".to_string(), c.password.clone());
                    c.password = "${DEFNEX_TARGET_PASSWORD}".to_string();
                }
            }
            TargetConfig::Couchbase(c) => {
                if !c.password.is_empty() && !is_placeholder(&c.password) {
                    secrets.insert("DEFNEX_TARGET_PASSWORD".to_string(), c.password.clone());
                    c.password = "${DEFNEX_TARGET_PASSWORD}".to_string();
                }
            }
            TargetConfig::S3(c) => {
                if !c.access_key_id.is_empty() && !is_placeholder(&c.access_key_id) {
                    secrets.insert(
                        "DEFNEX_TARGET_S3_ACCESS_KEY".to_string(),
                        c.access_key_id.clone(),
                    );
                    c.access_key_id = "${DEFNEX_TARGET_S3_ACCESS_KEY}".to_string();
                }
                if !c.secret_access_key.is_empty() && !is_placeholder(&c.secret_access_key) {
                    secrets.insert(
                        "DEFNEX_TARGET_S3_SECRET_KEY".to_string(),
                        c.secret_access_key.clone(),
                    );
                    c.secret_access_key = "${DEFNEX_TARGET_S3_SECRET_KEY}".to_string();
                }
            }
            TargetConfig::Iceberg(c) => {
                if let Some(cs) = c.catalog.client_secret.take().filter(|s| !s.is_empty()) {
                    if !is_placeholder(&cs) {
                        secrets.insert("DEFNEX_TARGET_POLARIS_CLIENT_SECRET".to_string(), cs);
                    }
                    c.catalog.client_secret =
                        Some("${DEFNEX_TARGET_POLARIS_CLIENT_SECRET}".to_string());
                }
                if let Some(bt) = c.catalog.bearer_token.take().filter(|s| !s.is_empty()) {
                    if !is_placeholder(&bt) {
                        secrets.insert("DEFNEX_TARGET_POLARIS_TOKEN".to_string(), bt);
                    }
                    c.catalog.bearer_token = Some("${DEFNEX_TARGET_POLARIS_TOKEN}".to_string());
                }
                if !c.s3.access_key_id.is_empty() && !is_placeholder(&c.s3.access_key_id) {
                    secrets.insert(
                        "DEFNEX_TARGET_S3_ACCESS_KEY".to_string(),
                        c.s3.access_key_id.clone(),
                    );
                    c.s3.access_key_id = "${DEFNEX_TARGET_S3_ACCESS_KEY}".to_string();
                }
                if !c.s3.secret_access_key.is_empty() && !is_placeholder(&c.s3.secret_access_key) {
                    secrets.insert(
                        "DEFNEX_TARGET_S3_SECRET_KEY".to_string(),
                        c.s3.secret_access_key.clone(),
                    );
                    c.s3.secret_access_key = "${DEFNEX_TARGET_S3_SECRET_KEY}".to_string();
                }
            }
            TargetConfig::Kafka(c) => {
                if let Some(pw) = c.sasl_password.take().filter(|p| !p.is_empty()) {
                    if !is_placeholder(&pw) {
                        secrets.insert("DEFNEX_TARGET_PASSWORD".to_string(), pw);
                    }
                    c.sasl_password = Some("${DEFNEX_TARGET_PASSWORD}".to_string());
                }
            }
        }

        (sanitized, secrets)
    }
}

fn is_placeholder(s: &str) -> bool {
    s.starts_with("${") && s.ends_with('}')
}

fn has_embedded_password(cs: &str) -> bool {
    cs.contains("password=") || (cs.contains("://") && cs.contains('@'))
}

fn mask_uri_or_kv_password(input: &str) -> String {
    if is_placeholder(input) {
        return input.to_string();
    }
    if let Some(scheme_idx) = input.find("://") {
        let prefix = &input[..scheme_idx + 3];
        let rest = &input[scheme_idx + 3..];
        if let Some(at_idx) = rest.find('@') {
            let userinfo = &rest[..at_idx];
            if let Some(colon_idx) = userinfo.find(':') {
                let user = &userinfo[..colon_idx];
                return format!("{prefix}{user}:{MASKED_SECRET}@{}", &rest[at_idx + 1..]);
            }
        }
    }
    if let Some(pw_idx) = input.find("password=") {
        let before = &input[..pw_idx + "password=".len()];
        let after = &input[pw_idx + "password=".len()..];
        let end = after.find([' ', ';']).unwrap_or(after.len());
        return format!("{before}{MASKED_SECRET}{}", &after[end..]);
    }
    input.to_string()
}

/// Parse a `KEY=VALUE` secrets file (ignoring blank lines and `#` comments).
pub fn parse_env_file(content: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let key = k.trim().to_string();
            let val = v.trim().trim_matches('"').to_string();
            if !key.is_empty() {
                map.insert(key, val);
            }
        }
    }
    map
}

/// Format a `KEY=VALUE` secrets map for local storage.
pub fn format_env_file(secrets: &BTreeMap<String, String>) -> String {
    let mut out = String::from("# Defnex CDC Secrets (do not commit to version control)\n");
    for (k, v) in secrets {
        let escaped = v.replace('\\', "\\\\").replace('"', "\\\"");
        out.push_str(&format!("{k}=\"{escaped}\"\n"));
    }
    out
}

/// Render Kubernetes `Secret` and `ConfigMap` YAML manifests from a `PipelineConfig`.
/// Passwords and connection URIs are placed in the `Secret`; all other definitions
/// (database hosts, ports, tables, mappings, mini-batch settings) are placed in `ConfigMap`.
pub fn render_k8s_manifests(
    config: &PipelineConfig,
    namespace: &str,
    name: &str,
) -> Result<String> {
    let (sanitized, secrets) = config.split_secrets();
    let toml_body = toml::to_string_pretty(&sanitized).map_err(|e| {
        ReplicatorError::config(format!("failed to serialize sanitized config to TOML: {e}"))
    })?;

    let mut out = String::new();
    out.push_str(&format!(
        "apiVersion: v1\nkind: Secret\nmetadata:\n  name: {name}-secrets\n  namespace: {namespace}\n  labels:\n    app.kubernetes.io/name: defnex\n    app.kubernetes.io/instance: {name}\ntype: Opaque\nstringData:\n"
    ));
    if secrets.is_empty() {
        out.push_str("  # No inline secrets extracted; add credentials here if needed\n");
    } else {
        for (k, v) in &secrets {
            let escaped = v.replace('\\', "\\\\").replace('"', "\\\"");
            out.push_str(&format!("  {k}: \"{escaped}\"\n"));
        }
    }

    out.push_str("---\n");
    out.push_str(&format!(
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {name}-config\n  namespace: {namespace}\n  labels:\n    app.kubernetes.io/name: defnex\n    app.kubernetes.io/instance: {name}\ndata:\n  pipeline.toml: |\n"
    ));
    for line in toml_body.lines() {
        out.push_str("    ");
        out.push_str(line);
        out.push('\n');
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use crate::config::{
        CheckpointConfig, EngineConfig, OracleSourceConfig, PostgresTargetConfig,
        TableMappingConfig, TlsConfig,
    };

    use super::*;

    fn sample_oracle_to_pg() -> PipelineConfig {
        PipelineConfig {
            pipeline_id: "defnex-test".to_string(),
            engine: EngineConfig::default(),
            checkpoint: CheckpointConfig {
                path: PathBuf::from("/var/lib/defnex/cp.json"),
            },
            source: SourceConfig::Oracle(OracleSourceConfig {
                host: "oracle-src".to_string(),
                port: 1521,
                service_name: "ORCLPDB1".to_string(),
                username: "cdc_user".to_string(),
                password: "super-secret-oracle-pw".to_string(),
                schemas: vec!["APP".to_string()],
                tables: vec!["ORDERS".to_string()],
                start_scn: None,
                committed_data_only: true,
                poll_interval_ms: 250,
                dictionary_mode: "DICT_FROM_ONLINE_CATALOG".to_string(),
                tls: TlsConfig::default(),
            }),
            target: TargetConfig::Postgres(PostgresTargetConfig {
                connection_string: None,
                host: Some("pg-dst".to_string()),
                port: Some(5432),
                database: Some("analytics".to_string()),
                username: Some("postgres".to_string()),
                password: Some("super-secret-pg-pw".to_string()),
                default_schema: Some("public".to_string()),
                auto_create_target: true,
                max_params_per_stmt: 32_000,
                tls: TlsConfig::default(),
            }),
            mappings: vec![TableMappingConfig {
                source_namespace: Some("APP".to_string()),
                source_name: "ORDERS".to_string(),
                target_namespace: Some("public".to_string()),
                target_name: "orders".to_string(),
                key_columns: vec!["ID".to_string()],
                ..Default::default()
            }],
        }
    }

    #[test]
    fn split_secrets_and_k8s_manifests_keep_passwords_out_of_configmap() {
        let cfg = sample_oracle_to_pg();
        let (sanitized, secrets) = cfg.split_secrets();

        assert_eq!(
            secrets.get("DEFNEX_SOURCE_PASSWORD").map(String::as_str),
            Some("super-secret-oracle-pw")
        );
        assert_eq!(
            secrets.get("DEFNEX_TARGET_PASSWORD").map(String::as_str),
            Some("super-secret-pg-pw")
        );

        let yaml = render_k8s_manifests(&cfg, "defnex-ns", "defnex").expect("render k8s");
        assert!(yaml.contains("kind: Secret"));
        assert!(yaml.contains("kind: ConfigMap"));
        let configmap_part = yaml.split("kind: ConfigMap").nth(1).unwrap();
        assert!(!configmap_part.contains("super-secret-oracle-pw"));
        assert!(!configmap_part.contains("super-secret-pg-pw"));
        assert!(configmap_part.contains("${DEFNEX_SOURCE_PASSWORD}"));
        assert!(configmap_part.contains("${DEFNEX_TARGET_PASSWORD}"));

        // Re-resolving sanitized config restores original passwords
        let mut resolved = sanitized;
        resolved
            .resolve_secrets_with(&|k| secrets.get(k).cloned())
            .expect("resolve secrets");
        match (&resolved.source, &resolved.target) {
            (SourceConfig::Oracle(s), TargetConfig::Postgres(t)) => {
                assert_eq!(s.password, "super-secret-oracle-pw");
                assert_eq!(t.password.as_deref(), Some("super-secret-pg-pw"));
            }
            _ => panic!("unexpected engine types"),
        }
    }

    #[test]
    fn masked_and_merge_preserve_existing_secrets() {
        let existing = sample_oracle_to_pg();
        let mut incoming = existing.masked();
        match &incoming.source {
            SourceConfig::Oracle(s) => assert_eq!(s.password, MASKED_SECRET),
            _ => panic!("expected oracle"),
        }
        incoming.merge_masked_secrets(&existing);
        match &incoming.source {
            SourceConfig::Oracle(s) => assert_eq!(s.password, "super-secret-oracle-pw"),
            _ => panic!("expected oracle"),
        }
    }

    #[test]
    fn resolve_placeholders_supports_defaults_and_errors_on_missing() {
        let v = resolve_placeholders("pw=${MISSING:-fallback}", &|_| None).unwrap();
        assert_eq!(v, "pw=fallback");

        let err = resolve_placeholders("${DEFINITELY_MISSING}", &|_| None).unwrap_err();
        assert!(err.to_string().contains("DEFINITELY_MISSING"));
    }
}
