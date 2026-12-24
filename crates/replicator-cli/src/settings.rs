//! UI settings and local, immutable credential bindings for file and PostgreSQL workspaces.
use replicator_core::{
    parse_env_file, resolve_placeholders, DatabaseDefinition, ReplicatorError, Result,
    WorkspaceConfig, MASKED_SECRET,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

pub fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut buf = path.as_os_str().to_owned();
    buf.push(suffix);
    buf.into()
}

pub fn read_optional(path: &Path) -> Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == io::ErrorKind::NotFound && fs::symlink_metadata(path).is_err() => {
            Ok(None)
        }
        Err(e) => Err(ReplicatorError::config(format!(
            "cannot read '{}': {e}",
            path.display()
        ))),
    }
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn stage(path: &Path, bytes: &[u8]) -> Result<NamedTempFile> {
    let dir = parent(path);
    fs::create_dir_all(dir)?;
    let mut temp = NamedTempFile::new_in(dir)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    Ok(temp)
}

fn publish(temp: NamedTempFile, path: &Path) -> Result<()> {
    temp.persist(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    fs::File::open(parent(path))?.sync_all()?;
    Ok(())
}

pub fn replace_settings(path: &Path, text: &str) -> Result<()> {
    writable(path)?;
    publish(stage(path, text.as_bytes())?, path)
}

fn writable(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.is_file() || meta.permissions().readonly() => {
            Err(ReplicatorError::config(format!(
                "cannot replace read-only or linked settings file '{}'",
                path.display()
            )))
        }
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}

// Never replace a value that the current or backup TOML could still reference.
// Keep the original file text, including comments and unrelated variables.
fn bind_secret(
    env: &mut String,
    values: &mut BTreeMap<String, String>,
    base: &str,
    value: &str,
    reserved: &BTreeSet<String>,
) -> Result<String> {
    if value == MASKED_SECRET
        || value.contains(['\n', '\r'])
        || value.starts_with('"')
        || value.ends_with('"')
    {
        return Err(ReplicatorError::config(
            "credential cannot be represented in secrets.env; use an external placeholder",
        ));
    }
    let mut key = base.to_owned();
    let mut n = 1;
    loop {
        match values.get(&key) {
            Some(existing) if existing == value => break,
            None if !reserved.contains(&key) && std::env::var_os(&key).is_none() => {
                if !env.is_empty() && !env.ends_with('\n') {
                    env.push('\n');
                }
                env.push_str(&format!("{key}=\"{value}\"\n"));
                values.insert(key.clone(), value.to_owned());
                break;
            }
            _ => {
                n += 1;
                key = format!("{base}_{n}");
            }
        }
    }
    Ok(format!("${{{key}}}"))
}

fn prepare_workspace(
    incoming: &WorkspaceConfig,
    raw: &WorkspaceConfig,
    resolved: &WorkspaceConfig,
    env: &mut String,
) -> Result<WorkspaceConfig> {
    let mut disk = incoming.clone();
    let mut values = parse_env_file(env);
    for (id, db) in &mut disk.databases {
        let old = raw.databases.get(id);
        let current = resolved.databases.get(id);
        let prefix = replicator_core::workspace::sanitize_env_key(id);
        let mut bind = |field: &mut Option<String>,
                        get: fn(&DatabaseDefinition) -> &Option<String>,
                        suffix: &str|
         -> Result<()> {
            let Some(value) = field.as_ref() else {
                return Ok(());
            };
            if let (Some(original), Some(previous)) = (old, current) {
                if get(previous) == field
                    && get(original).as_deref().is_some_and(|v| v.contains("${"))
                {
                    *field = get(original).clone();
                    return Ok(());
                }
            }
            if value.is_empty()
                || (value.starts_with("${") && value.ends_with('}'))
                || suffix.is_empty()
            {
                return Ok(());
            }
            let base = format!("DEFNEX_DB_{prefix}_{suffix}");
            *field = Some(bind_secret(
                env,
                &mut values,
                &base,
                value,
                &BTreeSet::new(),
            )?);
            Ok(())
        };
        bind(&mut db.password, |d| &d.password, "PASSWORD")?;
        bind(&mut db.uri, |d| &d.uri, "URI")?;
        bind(&mut db.access_key_id, |d| &d.access_key_id, "ACCESS_KEY")?;
        bind(
            &mut db.secret_access_key,
            |d| &d.secret_access_key,
            "SECRET_KEY",
        )?;
        bind(&mut db.polaris_client_id, |d| &d.polaris_client_id, "")?;
        bind(
            &mut db.polaris_client_secret,
            |d| &d.polaris_client_secret,
            "POLARIS_SECRET",
        )?;
        let protected = db
            .connection_string
            .as_ref()
            .is_some_and(|s| s.contains('@') || s.to_lowercase().contains("password="));
        bind(
            &mut db.connection_string,
            |d| &d.connection_string,
            if protected { "CONN" } else { "" },
        )?;
    }
    if parse_env_file(env) != values {
        return Err(ReplicatorError::config("secrets would not round-trip"));
    }
    Ok(disk)
}

mod external;

// A PostgreSQL workspace may contain a complete reference, never a template
// with embedded credentials or a literal fallback.
fn reference(value: &str) -> Option<&str> {
    let key = value.strip_prefix("${")?.strip_suffix('}')?;
    if let Some(alias) = key.strip_prefix("external:") {
        return external::valid_alias(alias).then_some(key);
    }
    if let Some(path) = key.strip_prefix("file:") {
        return (!path.is_empty()
            && path == path.trim()
            && !path.contains(['$', '{', '}', '\0', '\r', '\n'])
            && !path.contains(":-")
            && (path.starts_with('/') || Path::new(path).is_absolute()))
        .then_some(key);
    }
    let mut bytes = key.bytes();
    (bytes
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        && bytes.all(|c| c.is_ascii_alphanumeric() || c == b'_'))
    .then_some(key)
}

struct Credential<'a> {
    value: &'a mut String,
    key: String,
    original: Option<&'a str>,
    previous: Option<&'a str>,
    public: bool,
}

// Use the same inventory when importing, checking DB reads, editing, resolving and
// redacting. Match masks by identity so reordering tables cannot swap their salts.
fn credentials<'a>(
    ws: &'a mut WorkspaceConfig,
    prior: Option<(&'a WorkspaceConfig, &'a WorkspaceConfig)>,
) -> Vec<Credential<'a>> {
    use replicator_core::workspace::sanitize_env_key;
    let mut fields = Vec::new();
    for (id, db) in &mut ws.databases {
        let prefix = sanitize_env_key(id);
        let mut add = |field: &'a mut Option<String>,
                       get: fn(&DatabaseDefinition) -> &Option<String>,
                       suffix: &str| {
            if let Some(value) = field {
                let read = |old: &'a WorkspaceConfig| {
                    old.databases.get(id).and_then(|d| get(d).as_deref())
                };
                let public = value != MASKED_SECRET
                    && !value.contains("${")
                    && match suffix {
                        "USERNAME" => {
                            !value.contains(['=', '?', '\r', '\n']) && !value.contains("://")
                        }
                        "S3_ENDPOINT" | "CATALOG_URI" => {
                            (value.starts_with("http://") || value.starts_with("https://"))
                                && !value.contains(['@', '?', '#', '=', '\r', '\n'])
                        }
                        _ => false,
                    };
                fields.push(Credential {
                    value,
                    key: format!("DEFNEX_DB_{prefix}_{suffix}"),
                    original: prior.and_then(|(raw, _)| read(raw)),
                    previous: prior.and_then(|(_, existing)| read(existing)),
                    public,
                });
            }
        };
        add(&mut db.username, |d| &d.username, "USERNAME");
        add(&mut db.password, |d| &d.password, "PASSWORD");
        add(&mut db.uri, |d| &d.uri, "URI");
        add(&mut db.connection_string, |d| &d.connection_string, "CONN");
        add(&mut db.access_key_id, |d| &d.access_key_id, "ACCESS_KEY");
        add(
            &mut db.secret_access_key,
            |d| &d.secret_access_key,
            "SECRET_KEY",
        );
        add(
            &mut db.polaris_client_id,
            |d| &d.polaris_client_id,
            "POLARIS_ID",
        );
        add(
            &mut db.polaris_client_secret,
            |d| &d.polaris_client_secret,
            "POLARIS_SECRET",
        );
        add(&mut db.s3_endpoint, |d| &d.s3_endpoint, "S3_ENDPOINT");
        add(
            &mut db.polaris_catalog_uri,
            |d| &d.polaris_catalog_uri,
            "CATALOG_URI",
        );
    }
    for job in &mut ws.jobs {
        for (i, mapping) in job.mappings.iter_mut().enumerate() {
            for (j, rule) in mapping.masking_rules.iter_mut().enumerate() {
                let Some(value) = rule.salt.as_mut() else {
                    continue;
                };
                let read = |old: &'a WorkspaceConfig| {
                    let old_job = old.jobs.iter().find(|x| x.job_id == job.job_id)?;
                    let mut matches = old_job
                        .mappings
                        .iter()
                        .filter(|m| {
                            m.source_namespace == mapping.source_namespace
                                && m.source_name == mapping.source_name
                        })
                        .flat_map(|m| &m.masking_rules)
                        .filter(|r| r.column == rule.column);
                    let salt = matches.next()?.salt.as_deref();
                    matches.next().is_none().then_some(salt).flatten()
                };
                fields.push(Credential {
                    value,
                    key: format!("DEFNEX_MASK_{}_{i}_{j}_SALT", sanitize_env_key(&job.job_id)),
                    original: prior.and_then(|(raw, _)| read(raw)),
                    previous: prior.and_then(|(_, existing)| read(existing)),
                    public: false,
                });
            }
        }
    }
    fields
}

pub(crate) fn validate_central(ws: &WorkspaceConfig) -> Result<()> {
    for db in ws.databases.values() {
        if db
            .host
            .iter()
            .chain(&db.hosts)
            .any(|host| host.contains(['@', '?', '#', '=', '\r', '\n']) || host.contains("${"))
        {
            return Err(ReplicatorError::config(
                "use a dedicated connection field for credentials",
            ));
        }
    }
    for field in credentials(&mut ws.clone(), None) {
        if !field.public && !field.value.is_empty() && reference(field.value).is_none() {
            return Err(ReplicatorError::config(
                "unsafe central workspace credential",
            ));
        }
    }
    Ok(())
}

pub(crate) fn masked_central(ws: &WorkspaceConfig) -> WorkspaceConfig {
    let mut copy = ws.clone();
    for field in credentials(&mut copy, None) {
        if !field.public && !field.value.is_empty() {
            *field.value = MASKED_SECRET.to_owned();
        }
    }
    copy
}

pub(crate) fn merge_central(
    incoming: &mut WorkspaceConfig,
    existing: &WorkspaceConfig,
) -> Result<()> {
    for field in credentials(incoming, Some((existing, existing))) {
        if field.value == MASKED_SECRET {
            *field.value = field
                .previous
                .filter(|v| !v.is_empty() && *v != MASKED_SECRET)
                .ok_or_else(|| {
                    ReplicatorError::config("missing original credential for masked field")
                })?
                .to_owned();
        }
    }
    Ok(())
}

fn resolve_value(value: &str, vars: &BTreeMap<String, String>) -> Result<String> {
    resolve_placeholders(value, &|key| {
        vars.get(key).cloned().or_else(|| std::env::var(key).ok())
    })
    .map_err(|_| ReplicatorError::config("cannot resolve central workspace credential"))
}

pub(crate) async fn resolve_central(ws: &mut WorkspaceConfig, secrets: &Path) -> Result<()> {
    validate_central(ws)?;
    let vars = parse_env_file(&read_optional(secrets)?.unwrap_or_default());
    let mut external = None;
    for field in credentials(ws, None) {
        if field.public {
            continue;
        }
        if let Some(alias) = reference(field.value).and_then(|k| k.strip_prefix("external:")) {
            if external.is_none() {
                external = Some(external::Resolver::from_env()?);
            }
            let resolver = external.as_mut().expect("initialized resolver");
            *field.value = resolver.get(alias).await?;
        } else {
            *field.value = resolve_value(field.value, &vars)?;
        }
    }
    Ok(())
}

// Publish only new local values before the caller commits the sanitized TOML.
// A failed DB transaction can leave unused bindings but cannot invalidate old ones.
pub(crate) fn prepare_central(
    secrets: &Path,
    incoming: &WorkspaceConfig,
    raw: &WorkspaceConfig,
    existing: &WorkspaceConfig,
) -> Result<String> {
    let before = read_optional(secrets)?.unwrap_or_default();
    let mut env = before.clone();
    let original_values = parse_env_file(&env);
    let mut values = original_values.clone();
    let mut disk = incoming.clone();
    let fields = credentials(&mut disk, Some((raw, existing)));
    // Avoid shadowing external bindings absent from the process doing the import.
    let reserved = fields
        .iter()
        .flat_map(|f| [Some(f.value.as_str()), f.original])
        .flatten()
        .filter_map(reference)
        .map(str::to_owned)
        .collect();
    for field in fields {
        if field.previous == Some(field.value.as_str()) {
            if let Some(old) = field.original.filter(|v| reference(v).is_some()) {
                *field.value = old.to_owned();
                continue;
            }
        }
        if field.public || field.value.is_empty() || reference(field.value).is_some() {
            continue;
        }
        if field.value.contains("${external:") {
            return Err(ReplicatorError::config(
                "Expected a complete external credential reference",
            ));
        }
        let value = resolve_value(field.value, &original_values)?;
        *field.value = bind_secret(&mut env, &mut values, &field.key, &value, &reserved)?;
    }
    if parse_env_file(&env) != values {
        return Err(ReplicatorError::config("secrets would not round-trip"));
    }
    let encode = |ws: &WorkspaceConfig| {
        toml::to_string_pretty(ws)
            .map_err(|_| ReplicatorError::config("cannot encode central workspace"))
    };
    let body = encode(&disk)?;
    let text = format!(
        "schema_version = {}\n\n{body}",
        replicator_core::config::CONFIG_SCHEMA_VERSION
    );
    let decoded = WorkspaceConfig::from_toml_str_unresolved(&text)
        .map_err(|_| ReplicatorError::config("cannot decode central workspace"))?;
    validate_central(&decoded)?;
    if encode(&decoded)? != body {
        return Err(ReplicatorError::config(
            "central workspace would not round-trip",
        ));
    }
    if before != env {
        replace_settings(secrets, &env)?;
    }
    Ok(text)
}

pub fn path_key(path: &Path) -> Result<PathBuf> {
    let key = if path.try_exists()? {
        fs::canonicalize(path)?
    } else if parent(path).try_exists()? {
        fs::canonicalize(parent(path))?.join(
            path.file_name()
                .ok_or_else(|| ReplicatorError::config("missing file name"))?,
        )
    } else {
        std::path::absolute(path)?
    };
    #[cfg(windows)]
    let key = PathBuf::from(key.to_string_lossy().to_lowercase());
    Ok(key)
}

pub fn save_workspace(
    config: &Path,
    secrets: &Path,
    incoming: &WorkspaceConfig,
    existing: &WorkspaceConfig,
) -> Result<()> {
    let original = read_optional(config)?;
    let raw = original
        .as_deref()
        .map(WorkspaceConfig::from_toml_str_unresolved)
        .transpose()?
        .unwrap_or_default();
    let before = read_optional(secrets)?.unwrap_or_default();
    let mut env = before.clone();
    let disk = prepare_workspace(incoming, &raw, existing, &mut env)?;
    let text = format!(
        "schema_version = {}\n\n{}",
        replicator_core::config::CONFIG_SCHEMA_VERSION,
        toml::to_string_pretty(&disk)
            .map_err(|_| ReplicatorError::config("cannot encode workspace"))?
    );
    WorkspaceConfig::from_toml_str_unresolved(&text)?;
    let backup = sibling(config, ".defnex.bak");
    let paths = [path_key(config)?, path_key(secrets)?, path_key(&backup)?];
    if paths[0] == paths[1] || paths[1] == paths[2] || paths[0] == paths[2] {
        return Err(ReplicatorError::config("settings paths must be distinct"));
    }
    for job in incoming.jobs.iter().chain(raw.jobs.iter()) {
        for p in [&job.checkpoint_path, &sibling(&job.checkpoint_path, ".bak")] {
            if paths.contains(&path_key(p)?) {
                return Err(ReplicatorError::config(
                    "a checkpoint overlaps a settings file",
                ));
            }
        }
    }
    writable(config)?;
    let staged = stage(config, text.as_bytes())?;
    let credentials = if before != env {
        writable(secrets)?;
        Some(stage(secrets, env.as_bytes())?)
    } else {
        None
    };
    if let Some(old) = original {
        writable(&backup)?;
        publish(stage(&backup, old.as_bytes())?, &backup)?;
    }
    if let Some(temp) = credentials {
        publish(temp, secrets)?;
    }
    publish(staged, config)
}
#[cfg(test)]
mod tests {
    use super::*;
    const FILE: &str = include_str!("../tests/fixtures/workspace-c60018a.toml");

    #[tokio::test]
    async fn central_import_hides_inline_credentials_and_masks_references() {
        let temp = tempfile::tempdir().unwrap();
        let secrets = temp.path().join("secrets.env");
        fs::write(&secrets, "# keep\nEXTERNAL=literal${NOT_EXPANDED}\n").unwrap();
        let mut ws = WorkspaceConfig::from_toml_str_unresolved(FILE).unwrap();
        let db = ws.databases.get_mut("a").unwrap();
        db.password = Some("${EXTERNAL}".into());
        db.uri = Some("mongodb://local/test?password=sensitive-uri".into());
        db.connection_string = Some("Host=local;Pwd=sensitive-connection".into());
        db.access_key_id = Some("sensitive-id".into());
        db.secret_access_key = Some("sensitive-key".into());
        db.polaris_client_id = Some("sensitive-client".into());
        db.polaris_client_secret = Some("${DEFNEX_TEST_UNSET_41FB5:-sensitive-default}".into());
        db.polaris_catalog_uri = Some("https://admin:sensitive-catalog@host/".into());
        db.s3_endpoint = Some("https://storage.example.test".into());
        ws.databases.get_mut("b").unwrap().password = Some("sensitive-b".into());
        ws.jobs[0].mappings[0].masking_rules[0].salt = Some("sensitive-salt".into());
        let empty = WorkspaceConfig::default();
        let text = prepare_central(&secrets, &ws, &empty, &empty).unwrap();
        assert!(text.starts_with("schema_version = "));
        assert!(text.contains("${EXTERNAL}"));
        assert!(!text.contains("sensitive"));
        assert!(!text.contains(":-"));
        let raw = WorkspaceConfig::from_toml_str_unresolved(&text).unwrap();
        let mut edit = masked_central(&raw);
        let db = &edit.databases["a"];
        assert_eq!(db.username.as_deref(), Some("alice"));
        assert_eq!(
            db.s3_endpoint.as_deref(),
            Some("https://storage.example.test")
        );
        assert_eq!(db.polaris_catalog_uri.as_deref(), Some(MASKED_SECRET));
        assert_eq!(db.connection_string.as_deref(), Some(MASKED_SECRET));
        assert_eq!(db.access_key_id.as_deref(), Some(MASKED_SECRET));
        assert_eq!(
            edit.jobs[0].mappings[0].masking_rules[0].salt.as_deref(),
            Some(MASKED_SECRET)
        );
        assert!(!toml::to_string(&edit).unwrap().contains("${"));
        merge_central(&mut edit, &raw).unwrap();
        assert_eq!(prepare_central(&secrets, &edit, &raw, &raw).unwrap(), text);
        resolve_central(&mut edit, &secrets).await.unwrap();
        assert_eq!(
            edit.databases["a"].password.as_deref(),
            Some("literal${NOT_EXPANDED}")
        );
        assert_eq!(
            edit.databases["a"].polaris_client_secret.as_deref(),
            Some("sensitive-default")
        );
        assert_eq!(
            edit.jobs[0].mappings[0].masking_rules[0].salt.as_deref(),
            Some("sensitive-salt")
        );
        assert_eq!(prepare_central(&secrets, &edit, &raw, &edit).unwrap(), text);
    }

    #[tokio::test]
    async fn central_rotations_preserve_old_values_and_unresolved_bindings() {
        let temp = tempfile::tempdir().unwrap();
        let secrets = temp.path().join("secrets.env");
        let mut ws = WorkspaceConfig::from_toml_str_unresolved(FILE).unwrap();
        let empty = WorkspaceConfig::default();
        let original = prepare_central(&secrets, &ws, &empty, &empty).unwrap();
        assert!(!secrets.exists());
        let raw = WorkspaceConfig::from_toml_str_unresolved(&original).unwrap();
        ws.databases.get_mut("a").unwrap().password = Some("first".into());
        let text = prepare_central(&secrets, &ws, &raw, &raw).unwrap();
        assert!(text.contains("${DEFNEX_DB_A_PASSWORD_2}"));
        let mut old = WorkspaceConfig::from_toml_str_unresolved(&text).unwrap();
        ws.databases.get_mut("a").unwrap().password = Some("next".into());
        ws.databases.get_mut("b").unwrap().password = Some("fixed".into());
        let next = prepare_central(&secrets, &ws, &old, &old).unwrap();
        // The second connection's external variable is absent on this machine.
        old.databases.remove("b");
        resolve_central(&mut old, &secrets).await.unwrap();
        assert_eq!(old.databases["a"].password.as_deref(), Some("first"));
        let mut current = WorkspaceConfig::from_toml_str_unresolved(&next).unwrap();
        resolve_central(&mut current, &secrets).await.unwrap();
        assert_eq!(current.databases["a"].password.as_deref(), Some("next"));
    }

    #[test]
    fn central_rejects_unsafe_snapshots_and_orphaned_masks_without_disclosing_values() {
        let temp = tempfile::tempdir().unwrap();
        let secrets = temp.path().join("secrets.env");
        let empty = WorkspaceConfig::default();
        let mut ws = WorkspaceConfig::from_toml_str_unresolved(FILE).unwrap();
        for value in [
            "sensitive",
            "${A:-sensitive}",
            "${A}sensitive${B}",
            "${file:/x}sensitive${B}",
        ] {
            ws.databases.get_mut("a").unwrap().password = Some(value.into());
            assert!(!validate_central(&ws)
                .unwrap_err()
                .to_string()
                .contains("sensitive"));
        }
        ws.databases.get_mut("a").unwrap().password = Some("${file:/run/secrets/db}".into());
        validate_central(&ws).unwrap();
        let mut edit = masked_central(&ws);
        assert!(merge_central(&mut edit, &empty).is_err());
        ws.databases.get_mut("a").unwrap().password = Some("sensitive".into());
        for value in ["sensitive\ninvalid", "sensitive${BROKEN", MASKED_SECRET] {
            ws.databases.get_mut("b").unwrap().password = Some(value.into());
            let err = prepare_central(&secrets, &ws, &empty, &empty).unwrap_err();
            assert!(!err.to_string().contains("sensitive"));
            assert!(!secrets.exists());
        }
    }

    #[test]
    fn rotations_keep_custom_bindings_and_both_generations_working() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("workspace.toml");
        let secrets = temp.path().join("custom.env");
        let original = FILE.replace("DEFNEX_DB_A_PASSWORD", "EXTERNAL_PASSWORD");
        fs::write(&path, &original).unwrap();
        let raw="# keep this comment\r\nEXTERNAL_PASSWORD=custom\r\nDEFNEX_DB_B_PASSWORD=before\r\nUNRELATED=x=y";
        fs::write(&secrets, raw).unwrap();
        let read = |path: &Path| {
            let vars = parse_env_file(&fs::read_to_string(&secrets).unwrap());
            WorkspaceConfig::from_toml_file_with_lookup(path, &|name| vars.get(name).cloned())
                .unwrap()
        };
        let old = read(&path);
        let mut next = old.masked();
        next.merge_masked_secrets(&old);
        next.jobs[0].engine.batch_size = 350;
        save_workspace(&path, &secrets, &next, &old).unwrap();
        assert_eq!(fs::read_to_string(&secrets).unwrap(), raw);
        let bak = sibling(&path, ".defnex.bak");
        assert_eq!(fs::read_to_string(&bak).unwrap(), original);
        let existing = read(&path);
        let password = r#"after\with=spaces and punctuation!"#;
        next.databases.get_mut("b").unwrap().password = Some(password.into());
        save_workspace(&path, &secrets, &next, &existing).unwrap();
        assert_eq!(
            read(&bak).databases["b"].password.as_deref(),
            Some("before")
        );
        assert_eq!(
            read(&path).databases["b"].password.as_deref(),
            Some(password)
        );
        assert_eq!(read(&path).jobs[0].engine.batch_size, 350);
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("${EXTERNAL_PASSWORD}"));
        assert!(!text.contains(password));
        assert!(fs::read_to_string(secrets).unwrap().starts_with(raw));
    }

    #[test]
    fn failed_staging_and_incompatible_documents_leave_originals_intact() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("workspace.toml");
        let secrets = temp.path().join("secrets.env");
        let old = WorkspaceConfig::from_toml_str_unresolved(FILE).unwrap();
        let mut incoming = old.clone();
        incoming.databases.get_mut("a").unwrap().password = Some("new".into());
        fs::write(&path, FILE).unwrap();
        fs::write(&secrets, "ORIGINAL=value").unwrap();
        fs::create_dir(sibling(&path, ".defnex.bak")).unwrap();
        assert!(save_workspace(&path, &secrets, &incoming, &old).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), FILE);
        assert_eq!(fs::read_to_string(&secrets).unwrap(), "ORIGINAL=value");
        assert!(save_workspace(&path, temp.path(), &incoming, &old).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), FILE);
        let future = format!("schema_version=99\n{FILE}");
        fs::write(&path, &future).unwrap();
        assert!(save_workspace(&path, &secrets, &incoming, &old).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), future);
    }
}
