//! The same transport policy applies to producers and consumers.
use std::path::Path;
use std::sync::Arc;

use replicator_core::{ReplicatorError, Result, TlsConfig};
use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};

pub(super) async fn connect(
    brokers: &[String],
    tls: &TlsConfig,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<Client> {
    bootstrap(builder(brokers, tls, username, password).await?).await
}

pub(super) async fn producer(
    brokers: &[String],
    tls: &TlsConfig,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<Client> {
    // No hidden error backoff/replay for non-idempotent Produce requests.
    // Consumer reconnects keep their normal backoff.
    let client = builder(brokers, tls, username, password)
        .await?
        .backoff_config(rskafka::BackoffConfig {
            deadline: Some(std::time::Duration::ZERO),
            ..Default::default()
        });
    bootstrap(client).await
}

async fn bootstrap(client: ClientBuilder) -> Result<Client> {
    // rskafka retries the initial metadata fetch indefinitely, even on TLS rejection.
    // Bound bootstrap only so we never cancel an in-flight write here.
    tokio::time::timeout(std::time::Duration::from_secs(15), client.build())
        .await
        .map_err(|_| {
            ReplicatorError::transient(
                "Kafka connect timed out after 15s. Check broker reachability, TLS and SASL settings",
            )
        })?
        .map_err(|e| ReplicatorError::transient(format!("Kafka connect failed: {e}")))
}

async fn builder(
    brokers: &[String],
    tls: &TlsConfig,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<ClientBuilder> {
    if tls.danger_accept_invalid_certs {
        return Err(ReplicatorError::config(
            "Kafka requires certificate verification. Remove danger_accept_invalid_certs",
        ));
    }
    let mut client = ClientBuilder::new(brokers.to_vec());
    if tls.enabled {
        client = client.tls_config(Arc::new(client_tls(tls).await?));
    } else if tls.ca_cert_path.is_some()
        || tls.client_cert_path.is_some()
        || tls.client_key_path.is_some()
    {
        return Err(ReplicatorError::config(
            "Kafka certificate settings require tls.enabled = true",
        ));
    }
    match (username, password) {
        (None, None) => Ok(client),
        (Some(user), Some(pass)) if !user.trim().is_empty() && !pass.trim().is_empty() => {
            if !tls.enabled {
                return Err(ReplicatorError::config(
                    "Kafka SASL/PLAIN requires tls.enabled = true",
                ));
            }
            Ok(client.sasl_config(SaslConfig::Plain(Credentials::new(
                user.to_owned(),
                pass.to_owned(),
            ))))
        }
        _ => Err(ReplicatorError::config(
            "Kafka SASL requires both a nonempty username and password",
        )),
    }
}

async fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let bytes = tokio::fs::read(path)
        .await
        .map_err(|_| ReplicatorError::config("cannot read Kafka TLS certificate file"))?;
    if bytes.first() == Some(&0x30) {
        return Ok(vec![CertificateDer::from(bytes)]);
    }
    let certs = CertificateDer::pem_slice_iter(&bytes)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| ReplicatorError::config("invalid Kafka TLS certificate PEM"))?;
    if certs.is_empty() {
        return Err(ReplicatorError::config("no Kafka TLS certificates found"));
    }
    Ok(certs)
}

async fn client_tls(tls: &TlsConfig) -> Result<ClientConfig> {
    // Use only the operator's trust anchors when a private CA is specified.
    let mut roots = RootCertStore::empty();
    if let Some(path) = &tls.ca_cert_path {
        for cert in certificates(path).await? {
            roots
                .add(cert)
                .map_err(|_| ReplicatorError::config("invalid Kafka CA certificate"))?;
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    // Other database clients can enable a different rustls provider in this process.
    let builder = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| ReplicatorError::config("Kafka TLS protocol configuration failed"))?
    .with_root_certificates(roots);
    match (&tls.client_cert_path, &tls.client_key_path) {
        (None, None) => Ok(builder.with_no_client_auth()),
        (Some(cert), Some(key)) => {
            let chain = certificates(cert).await?;
            let bytes = tokio::fs::read(key)
                .await
                .map_err(|_| ReplicatorError::config("cannot read Kafka TLS client key"))?;
            let key = PrivateKeyDer::from_pem_slice(&bytes)
                .or_else(|_| PrivateKeyDer::try_from(bytes))
                .map_err(|_| ReplicatorError::config("invalid Kafka TLS client key"))?;
            builder.with_client_auth_cert(chain, key).map_err(|_| {
                ReplicatorError::config("invalid Kafka TLS client certificate or key pair")
            })
        }
        _ => Err(ReplicatorError::config(
            "Kafka mTLS requires both client_cert_path and client_key_path",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sasl_requires_tls_and_complete_credentials() {
        let mut tls = TlsConfig::default();
        assert!(builder(&[], &tls, None, None).await.is_ok());
        let err = builder(&[], &tls, Some("user"), Some("secret-marker"))
            .await
            .unwrap_err();
        assert!(err.message.contains("tls.enabled"));
        assert!(!err.message.contains("secret-marker"));
        tls.enabled = true;
        assert!(builder(&[], &tls, Some("user"), Some("pass")).await.is_ok());
        for (user, pass) in [
            (Some("user"), None),
            (None, Some("pass")),
            (Some(" "), Some("pass")),
            (Some("user"), Some("")),
        ] {
            assert!(builder(&[], &tls, user, pass).await.is_err());
        }
    }

    #[tokio::test]
    async fn tls_broker_connection_starts_with_a_handshake() {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let brokers = [listener.local_addr().unwrap().to_string()];
        let tls = TlsConfig {
            enabled: true,
            ..Default::default()
        };
        let handshake = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut header = [0u8; 6];
            socket.read_exact(&mut header).await.unwrap();
            assert_eq!(header[0], 22, "expected TLS handshake record");
            assert_eq!(header[5], 1, "expected TLS ClientHello");
        };
        tokio::select! {
            _ = connect(&brokers, &tls, Some("user"), Some("pass")) => panic!("unexpected broker response"),
            _ = handshake => (),
            _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("TLS handshake timed out"),
        }
    }

    #[tokio::test]
    async fn invalid_or_ignored_tls_material_fails_before_connecting() {
        let ca = tempfile::NamedTempFile::new().unwrap();
        let mut tls = TlsConfig {
            ca_cert_path: Some(ca.path().into()),
            ..Default::default()
        };
        assert!(builder(&[], &tls, None, None).await.is_err());
        tls.enabled = true;
        assert!(builder(&[], &tls, None, None).await.is_err());
        std::fs::write(ca.path(), b"0bad DER").unwrap();
        assert!(builder(&[], &tls, None, None).await.is_err());
        tls.ca_cert_path = None;
        tls.client_cert_path = Some(ca.path().into());
        assert!(builder(&[], &tls, None, None).await.is_err());
        tls.client_cert_path = None;
        tls.danger_accept_invalid_certs = true;
        assert!(builder(&[], &tls, None, None).await.is_err());
    }
}
