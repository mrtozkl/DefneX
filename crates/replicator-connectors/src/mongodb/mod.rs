pub mod oplog;
pub mod source;
pub mod target;

pub use oplog::{bson_to_canonical, canonical_to_bson, decode_oplog_doc, OplogStream};
pub use source::MongoOplogSource;
pub use target::MongoTargetWriter;

use mongodb::error::{
    Error as MongoError, ErrorKind as MongoErrorKind, RETRYABLE_ERROR, RETRYABLE_WRITE_ERROR,
    TRANSIENT_TRANSACTION_ERROR,
};
use mongodb::options::{ClientOptions, Tls, TlsOptions};
use replicator_core::{ReplicatorError, Result, TlsConfig};

pub(crate) async fn build_mongo_client(uri: &str, tls: &TlsConfig) -> Result<mongodb::Client> {
    let mut opts = ClientOptions::parse(uri)
        .await
        .map_err(|e| map_mongo_error("parse mongodb URI", e))?;

    if tls.enabled {
        let mut tls_opts = TlsOptions::default();
        if tls.danger_accept_invalid_certs {
            tls_opts.allow_invalid_certificates = Some(true);
        }
        if let Some(ca_path) = &tls.ca_cert_path {
            tls_opts.ca_file_path = Some(ca_path.clone());
        }
        if let Some(cert_path) = &tls.client_cert_path {
            tls_opts.cert_key_file_path = Some(cert_path.clone());
        }
        opts.tls = Some(Tls::Enabled(tls_opts));
    }

    mongodb::Client::with_options(opts).map_err(|e| map_mongo_error("create mongodb client", e))
}

pub(crate) fn map_mongo_error(context: &str, err: MongoError) -> ReplicatorError {
    if err.contains_label(RETRYABLE_WRITE_ERROR)
        || err.contains_label(TRANSIENT_TRANSACTION_ERROR)
        || err.contains_label(RETRYABLE_ERROR)
    {
        return ReplicatorError::transient(format!("mongodb {context}: {err}")).with_source(err);
    }

    let is_transient = match err.kind.as_ref() {
        MongoErrorKind::Io(_)
        | MongoErrorKind::ConnectionPoolCleared { .. }
        | MongoErrorKind::ServerSelection { .. }
        | MongoErrorKind::DnsResolve { .. } => true,
        MongoErrorKind::Command(cmd) => matches!(
            cmd.code,
            6 | 7
                | 43
                | 50
                | 64
                | 89
                | 91
                | 134
                | 189
                | 262
                | 9001
                | 10058
                | 10107
                | 11600
                | 11602
                | 13435
                | 13436
        ),
        _ => false,
    };

    if is_transient {
        ReplicatorError::transient(format!("mongodb {context}: {err}")).with_source(err)
    } else {
        ReplicatorError::fatal(format!("mongodb {context}: {err}")).with_source(err)
    }
}
