//! File-backed UI settings. Only the final workspace rename activates new values.
use replicator_core::{
    parse_env_file, DatabaseDefinition, ReplicatorError, Result, WorkspaceConfig, MASKED_SECRET,
};
use std::{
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
            if value == MASKED_SECRET
                || value.contains(['\n', '\r'])
                || value.starts_with('"')
                || value.ends_with('"')
            {
                return Err(ReplicatorError::config(
                    "credential cannot be represented in secrets.env; use an external placeholder",
                ));
            }
            let base = format!("DEFNEX_DB_{prefix}_{suffix}");
            let mut key = base.clone();
            let mut n = 1;
            loop {
                match values.get(&key) {
                    Some(existing) if existing == value => break,
                    None if std::env::var_os(&key).is_none() => {
                        if !env.is_empty() && !env.ends_with('\n') {
                            env.push('\n');
                        }
                        env.push_str(&format!("{key}=\"{value}\"\n"));
                        values.insert(key.clone(), value.clone());
                        break;
                    }
                    _ => {
                        n += 1;
                        key = format!("{base}_{n}");
                    }
                }
            }
            *field = Some(format!("${{{key}}}"));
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
