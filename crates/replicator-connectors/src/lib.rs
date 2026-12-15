pub mod couchbase;
pub mod iceberg;
pub mod kafka;
pub mod mongodb;
pub mod mssql;
pub mod oracle;
pub mod postgres;
pub mod s3;

use std::sync::Arc;

use replicator_core::{
    CdcSourceReader, Result, SchemaMapper, SourceConfig, TargetConfig, TargetWriter,
};

pub use couchbase::{CouchbaseDcpSource, CouchbaseTargetWriter, DcpPacketStream};
pub use iceberg::{IcebergPolarisSource, IcebergTargetWriter, PolarisCatalogClient};
pub use kafka::{KafkaSourceReader, KafkaTargetWriter};
pub use mongodb::{MongoOplogSource, MongoTargetWriter, OplogStream};
pub use mssql::{MssqlCdcRowStream, MssqlCdcSource, MssqlTargetWriter};
pub use oracle::{OracleLogMinerRowStream, OracleLogMinerSource, OracleTargetWriter};
pub use postgres::{FrameStream, PostgresTargetWriter, PostgresWalSource};
pub use s3::{S3SourceReader, S3TargetWriter};

/// Factory registry wiring all 5 native CDC source readers and target writers.
pub struct ConnectorRegistry;

impl ConnectorRegistry {
    /// Instantiate a live CDC source reader matching the configured `SourceConfig` engine.
    pub fn create_source(
        config: &SourceConfig,
        mapper: Arc<SchemaMapper>,
    ) -> Result<Box<dyn CdcSourceReader>> {
        let reader: Box<dyn CdcSourceReader> = match config {
            SourceConfig::Postgres(cfg) => {
                Box::new(PostgresWalSource::from_live(cfg.clone(), mapper))
            }
            SourceConfig::MongoDb(cfg) => {
                Box::new(MongoOplogSource::from_live(cfg.clone(), mapper))
            }
            SourceConfig::Mssql(cfg) => Box::new(MssqlCdcSource::from_live(cfg.clone(), mapper)),
            SourceConfig::Oracle(cfg) => {
                Box::new(OracleLogMinerSource::from_live(cfg.clone(), mapper))
            }
            SourceConfig::Couchbase(cfg) => {
                Box::new(CouchbaseDcpSource::from_live(cfg.clone(), mapper))
            }
            SourceConfig::S3(cfg) => Box::new(S3SourceReader::from_live(cfg.clone(), mapper)),
            SourceConfig::Iceberg(cfg) => {
                Box::new(IcebergPolarisSource::from_live((**cfg).clone(), mapper))
            }
            SourceConfig::Kafka(cfg) => Box::new(KafkaSourceReader::from_live(cfg.clone(), mapper)),
        };
        Ok(reader)
    }

    /// Connect a live target writer matching the configured `TargetConfig` engine.
    pub async fn create_target(config: &TargetConfig) -> Result<Box<dyn TargetWriter>> {
        let writer: Box<dyn TargetWriter> = match config {
            TargetConfig::Postgres(cfg) => {
                Box::new(PostgresTargetWriter::connect(cfg.clone()).await?)
            }
            TargetConfig::MongoDb(cfg) => {
                Box::new(MongoTargetWriter::connect(cfg.clone()).await?)
            }
            TargetConfig::Mssql(cfg) => Box::new(MssqlTargetWriter::connect(cfg.clone()).await?),
            TargetConfig::Oracle(cfg) => {
                Box::new(OracleTargetWriter::connect(cfg.clone()).await?)
            }
            TargetConfig::Couchbase(cfg) => {
                Box::new(CouchbaseTargetWriter::connect(cfg.clone()).await?)
            }
            TargetConfig::S3(cfg) => Box::new(S3TargetWriter::connect(cfg.clone()).await?),
            TargetConfig::Iceberg(cfg) => {
                Box::new(IcebergTargetWriter::connect((**cfg).clone()).await?)
            }
            TargetConfig::Kafka(cfg) => {
                Box::new(KafkaTargetWriter::connect(cfg.clone()).await?)
            }
        };
        Ok(writer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use replicator_core::{
        CouchbaseSourceConfig, EngineKind, MongoSourceConfig, MssqlSourceConfig,
        OracleSourceConfig, PostgresSourceConfig, TlsConfig,
    };

    #[test]
    fn connector_registry_create_source_instantiates_all_five_engines() {
        let pg_cfg = SourceConfig::Postgres(PostgresSourceConfig {
            connection_string: Some("host=localhost dbname=app user=rep".to_string()),
            host: None,
            port: None,
            database: None,
            username: None,
            password: None,
            slot_name: "rep_slot".to_string(),
            publication_name: "rep_pub".to_string(),
            create_slot_if_missing: true,
            use_test_decoding: false,
            start_lsn: None,
            status_interval_ms: 5000,
            tls: TlsConfig::default(),
        });
        let pg_mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let pg_src = ConnectorRegistry::create_source(&pg_cfg, pg_mapper).unwrap();
        assert_eq!(pg_src.engine(), EngineKind::Postgres);

        let mongo_cfg = SourceConfig::MongoDb(MongoSourceConfig {
            uri: "mongodb://localhost:27017".to_string(),
            database: Some("app".to_string()),
            collections: vec!["users".to_string()],
            batch_size: Some(100),
            poll_interval_ms: 250,
            tls: TlsConfig::default(),
        });
        let mongo_mapper = Arc::new(SchemaMapper::new(
            EngineKind::MongoDb,
            EngineKind::MongoDb,
            vec![],
        ));
        let mongo_src = ConnectorRegistry::create_source(&mongo_cfg, mongo_mapper).unwrap();
        assert_eq!(mongo_src.engine(), EngineKind::MongoDb);

        let mssql_cfg = SourceConfig::Mssql(MssqlSourceConfig {
            host: "127.0.0.1".to_string(),
            port: 1433,
            database: "app".to_string(),
            username: "sa".to_string(),
            password: "secret".to_string(),
            capture_instances: vec!["dbo_orders".to_string()],
            poll_interval_ms: 250,
            trust_server_certificate: true,
            tls: TlsConfig::default(),
        });
        let mssql_mapper = Arc::new(SchemaMapper::new(
            EngineKind::Mssql,
            EngineKind::Mssql,
            vec![],
        ));
        let mssql_src = ConnectorRegistry::create_source(&mssql_cfg, mssql_mapper).unwrap();
        assert_eq!(mssql_src.engine(), EngineKind::Mssql);

        let oracle_cfg = SourceConfig::Oracle(OracleSourceConfig {
            host: "127.0.0.1".to_string(),
            port: 1521,
            service_name: "FREEPDB1".to_string(),
            username: "c##cdc".to_string(),
            password: "secret".to_string(),
            schemas: vec!["HR".to_string()],
            tables: vec!["EMPLOYEES".to_string()],
            start_scn: None,
            committed_data_only: false,
            poll_interval_ms: 250,
            dictionary_mode: "DICT_FROM_ONLINE_CATALOG".to_string(),
            tls: TlsConfig::default(),
        });
        let oracle_mapper = Arc::new(SchemaMapper::new(
            EngineKind::Oracle,
            EngineKind::Oracle,
            vec![],
        ));
        let oracle_src = ConnectorRegistry::create_source(&oracle_cfg, oracle_mapper).unwrap();
        assert_eq!(oracle_src.engine(), EngineKind::Oracle);

        let cb_cfg = SourceConfig::Couchbase(CouchbaseSourceConfig {
            hosts: vec!["127.0.0.1:11210".to_string()],
            bucket: "default".to_string(),
            username: "Administrator".to_string(),
            password: "password".to_string(),
            scope: Some("_default".to_string()),
            collections: vec!["_default".to_string()],
            enable_collections: true,
            enable_compression: true,
            dcp_connection_name: Some("replicator-dcp".to_string()),
            buffer_ack_bytes: 1024 * 1024,
            tls: TlsConfig::default(),
        });
        let cb_mapper = Arc::new(SchemaMapper::new(
            EngineKind::Couchbase,
            EngineKind::Couchbase,
            vec![],
        ));
        let cb_src = ConnectorRegistry::create_source(&cb_cfg, cb_mapper).unwrap();
        assert_eq!(cb_src.engine(), EngineKind::Couchbase);
    }
}
