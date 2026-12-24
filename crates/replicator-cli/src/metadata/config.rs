use std::collections::BTreeMap;
use std::ffi::OsString;
use std::time::Duration;

use replicator_connectors::postgres::target::connect_pg;
use replicator_core::{ReplicatorError, Result, TlsConfig};
use tokio_postgres::{config::SslMode, Client, Config};

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub(crate) struct MetadataConfig {
    pg: Config,
    password_file: Option<std::path::PathBuf>,
    tls: TlsConfig,
}

impl MetadataConfig {
    fn current_config(&self) -> Result<Config> {
        let mut pg = self.pg.clone();
        if let Some(path) = &self.password_file {
            let invalid = || {
                ReplicatorError::config(
                    "Cannot read metadata password file. Expected a single nonempty UTF-8 line",
                )
            };
            if !std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.len() <= 65536) {
                return Err(invalid());
            }
            let contents = std::fs::read_to_string(path).map_err(|_| invalid())?;
            let password = contents
                .strip_suffix("\r\n")
                .or_else(|| contents.strip_suffix('\n'))
                .unwrap_or(&contents);
            if password.trim().is_empty() || password.contains(['\r', '\n', '\0']) {
                return Err(invalid());
            }
            pg.password(password);
        }
        Ok(pg)
    }
    /// Pass typed settings to libpq without a URI, shell, or credentials in argv.
    pub(super) fn configure_tool(&self, cmd: &mut tokio::process::Command) -> Result<&str> {
        let [tokio_postgres::config::Host::Tcp(host)] = self.pg.get_hosts() else {
            return Err(ReplicatorError::config(
                "Backup requires one TCP PostgreSQL host",
            ));
        };
        let database = self.pg.get_dbname().unwrap_or_default();
        if host.contains(',')
            || host.starts_with(['/', '@'])
            || host.is_empty()
            || database.is_empty()
            || database.contains('=')
            || database.contains("://")
        {
            return Err(ReplicatorError::config(
                "Backup requires a single host and literal database name",
            ));
        }
        let pg = self.current_config()?;
        let password = std::str::from_utf8(pg.get_password().unwrap_or_default())
            .map_err(|_| ReplicatorError::config("Invalid PostgreSQL password encoding"))?;
        cmd.env("PGHOST", host)
            .env("PGPORT", self.pg.get_ports()[0].to_string())
            .env("PGDATABASE", database)
            .env("PGUSER", self.pg.get_user().unwrap_or_default())
            .env("PGPASSWORD", password)
            .env("PGAPPNAME", "defnex-backup")
            .env("PGCONNECT_TIMEOUT", "10")
            .env("PGGSSENCMODE", "disable")
            .env(
                "PGSSLMODE",
                if self.tls.enabled {
                    "verify-full"
                } else {
                    "disable"
                },
            );
        if self.tls.enabled {
            cmd.env(
                "PGSSLROOTCERT",
                self.tls
                    .ca_cert_path
                    .as_deref()
                    .unwrap_or_else(|| std::path::Path::new("system")),
            );
        }
        Ok(database)
    }

    pub(crate) fn from_env() -> Result<Option<Self>> {
        Self::from_lookup(|name| std::env::var_os(name))
    }

    pub(super) fn recovery_target() -> Result<Option<(Self, String)>> {
        let config = Self::from_lookup(|name| {
            std::env::var_os(name.replace("DEFNEX_METADATA_", "DEFNEX_RECOVERY_"))
        })?;
        config
            .map(|cfg| {
                let name = std::env::var("DEFNEX_RECOVERY_DATABASE").map_err(|_| {
                    ReplicatorError::config("Set a separate DEFNEX_RECOVERY_DATABASE")
                })?;
                Ok((cfg, name))
            })
            .transpose()
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<OsString>) -> Result<Option<Self>> {
        let mut values = BTreeMap::new();
        for key in [
            "HOST",
            "PORT",
            "USER",
            "DATABASE",
            "PASSWORD",
            "PASSWORD_FILE",
            "TLS",
            "CA_FILE",
        ] {
            let name = format!("DEFNEX_METADATA_{key}");
            if let Some(raw) = lookup(&name) {
                let value = raw
                    .into_string()
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        ReplicatorError::config(format!("{name} must be nonempty UTF-8"))
                    })?;
                values.insert(key, value);
            }
        }

        // A Kubernetes Service named defnex-metadata can inject this link
        // into unrelated pods, including pods still using file checkpoints.
        if values.is_empty()
            || (values.len() == 1 && values.get("PORT").is_some_and(|v| v.starts_with("tcp://")))
        {
            return Ok(None);
        }

        let get = |key: &str| values.get(key).map(String::as_str);
        let required = |key: &str| {
            get(key).ok_or_else(|| {
                ReplicatorError::config(format!("DEFNEX_METADATA_{key} is required"))
            })
        };
        let port = get("PORT")
            .unwrap_or("5432")
            .parse::<u16>()
            .ok()
            .filter(|&port| port > 0)
            .ok_or_else(|| ReplicatorError::config("DEFNEX_METADATA_PORT must be 1 to 65535"))?;
        let enabled = get("TLS")
            .unwrap_or("true")
            .parse::<bool>()
            .map_err(|_| ReplicatorError::config("DEFNEX_METADATA_TLS must be true or false"))?;
        let tls = TlsConfig {
            enabled,
            ca_cert_path: get("CA_FILE").map(Into::into),
            ..Default::default()
        };
        if !enabled && tls.ca_cert_path.is_some() {
            return Err(ReplicatorError::config(
                "DEFNEX_METADATA_CA_FILE requires DEFNEX_METADATA_TLS=true",
            ));
        }

        // Use typed parameters so credentials never enter a URI or a log message.
        let mut pg = Config::new();
        let password_file = get("PASSWORD_FILE").map(Into::into);
        match (get("PASSWORD"), &password_file) {
            (Some(password), None) => {
                pg.password(password);
            }
            (None, Some(_)) => {}
            _ => {
                return Err(ReplicatorError::config(
                    "Set exactly one metadata PASSWORD or PASSWORD_FILE",
                ))
            }
        }
        pg.host(required("HOST")?)
            .port(port)
            .user(get("USER").unwrap_or("defnex"))
            .dbname(get("DATABASE").unwrap_or("defnex"))
            .application_name("defnex-metadata")
            .connect_timeout(TIMEOUT)
            .ssl_mode(if enabled {
                SslMode::Require
            } else {
                SslMode::Disable
            });
        Ok(Some(Self {
            pg,
            tls,
            password_file,
        }))
    }

    pub(crate) async fn connect(&self) -> Result<Client> {
        // The driver's connect_timeout covers individual TCP attempts only.
        tokio::time::timeout(TIMEOUT, connect_pg(&self.current_config()?, &self.tls))
            .await
            .map_err(|_| ReplicatorError::transient("metadata PostgreSQL connection timed out"))?
            .map_err(|e| {
                ReplicatorError::new(
                    e.kind(),
                    "metadata PostgreSQL connection failed. Check endpoint, credentials and TLS settings",
                )
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(vars: &[(&str, &str)]) -> Result<Option<MetadataConfig>> {
        MetadataConfig::from_lookup(|name| {
            let key = name.strip_prefix("DEFNEX_METADATA_").unwrap();
            vars.iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| OsString::from(v))
        })
    }

    #[test]
    fn only_unconfigured_processes_use_files() {
        assert!(read(&[]).unwrap().is_none());
        assert!(read(&[("PORT", "tcp://10.0.0.1:5432")]).unwrap().is_none());
        for key in [
            "HOST", "PASSWORD", "PORT", "USER", "DATABASE", "TLS", "CA_FILE",
        ] {
            assert!(read(&[(key, "value")]).is_err());
        }
    }

    #[test]
    fn backup_tools_preserve_tls_and_reject_connection_strings() {
        let vars = [
            ("HOST", "pg.internal"),
            ("PASSWORD", "not-an-argument"),
            ("CA_FILE", "root.pem"),
        ];
        let cfg = read(&vars).unwrap().unwrap();
        let mut cmd = tokio::process::Command::new("pg_dump");
        assert_eq!(cfg.configure_tool(&mut cmd).unwrap(), "defnex");
        let env: BTreeMap<_, _> = cmd
            .as_std()
            .get_envs()
            .map(|(k, v)| (k.to_str().unwrap(), v.unwrap().to_str().unwrap()))
            .collect();
        assert_eq!(env["PGSSLMODE"], "verify-full");
        assert_eq!(env["PGSSLROOTCERT"], "root.pem");
        assert_eq!(env["PGHOST"], "pg.internal");
        assert_eq!(env["PGPORT"], "5432");
        assert_eq!(cmd.as_std().get_args().count(), 0);
        for bad in [
            ("HOST", "one,two"),
            ("DATABASE", "host=other"),
            ("DATABASE", "postgres://other"),
        ] {
            let cfg = read(&[bad, vars[0], vars[1]]).unwrap().unwrap();
            assert!(cfg.configure_tool(&mut cmd).is_err());
        }
    }

    #[test]
    fn metadata_reloads_file_without_changing_endpoint() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("password");
        let path = file.to_str().unwrap();
        let cfg = read(&[("HOST", "localhost"), ("PASSWORD_FILE", path)])
            .unwrap()
            .unwrap();
        for value in ["first", "  second "] {
            std::fs::write(&file, format!("{value}\r\n")).unwrap();
            assert_eq!(
                cfg.current_config().unwrap().get_password(),
                Some(value.as_bytes())
            );
        }
        std::fs::write(&file, "abc\nxyz").unwrap();
        assert!(cfg.current_config().is_err());
        assert!(read(&[
            ("HOST", "localhost"),
            ("PASSWORD_FILE", path),
            ("PASSWORD", "bad")
        ])
        .is_err());
    }
    #[test]
    fn defaults_require_tls_and_preserve_literal_password() {
        let password = "  a@b:c/# ?  ";
        let cfg = read(&[("HOST", "localhost"), ("PASSWORD", password)])
            .unwrap()
            .unwrap();
        assert_eq!(cfg.pg.get_password(), Some(password.as_bytes()));
        assert_eq!(cfg.pg.get_ports(), &[5432]);
        assert_eq!(cfg.pg.get_user(), Some("defnex"));
        assert_eq!(cfg.pg.get_dbname(), Some("defnex"));
        assert_eq!(cfg.pg.get_ssl_mode(), SslMode::Require);
        assert!(cfg.tls.enabled && !cfg.tls.danger_accept_invalid_certs);
    }

    #[test]
    fn private_service_can_explicitly_disable_tls() {
        let mut vars = vec![
            ("HOST", "service"),
            ("PASSWORD", "example"),
            ("TLS", "false"),
            ("PORT", "6000"),
        ];
        let cfg = read(&vars).unwrap().unwrap();
        assert_eq!(cfg.pg.get_ssl_mode(), SslMode::Disable);
        assert!(!cfg.tls.enabled);
        assert_eq!(cfg.pg.get_ports(), &[6000]);
        vars.push(("CA_FILE", "ca.pem"));
        assert!(read(&vars).is_err());
    }

    #[test]
    fn invalid_settings_fail_without_exposing_values() {
        for bad in [
            ("PORT", "0"),
            ("PORT", "65536"),
            ("TLS", "flase"),
            ("USER", " "),
        ] {
            let error = read(&[("HOST", "db"), ("PASSWORD", "credential-marker"), bad])
                .err()
                .unwrap();
            assert!(!format!("{error:?}").contains("credential-marker"));
        }
    }
}
