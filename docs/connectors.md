# Source and target connectors

A connector can read a source or write to a target. Start with the source's position and retention requirements, then choose a target write strategy. A driver version alone does not establish compatibility with your schema, authentication policy or recovery requirements.

## Source positions and data models

| Engine | Source mechanism | Data Model |
|---|---|---|
| **Oracle** | LogMiner (`V$LOGMNR_CONTENTS`) + `SQL_REDO` parser (pure Rust via `oracle-rs`) | Relational |
| **PostgreSQL** | Logical Replication WAL (`pgoutput` / `test_decoding` + `StandbyStatusUpdate`) | Relational |
| **MSSQL** | SQL Server CDC (`tiberius` polling + LSN tracking) | Relational |
| **MongoDB** | Oplog (`local.oplog.rs` tailable cursor) | Document |
| **Couchbase** | Custom async Memcached Binary DCP client (with Snappy & XATTR support) | Document |
| **Amazon S3 / MinIO** | Incremental `ListObjectsV2` + `GetObject` (Parquet & JSONL, AWS SigV4) | Document |
| **Apache Iceberg (Polaris)** | Polaris REST Catalog snapshot polling + S3 Parquet/JSONL reading | Relational |
| **Apache Kafka** | Pure-Rust `rskafka` partition-offset polling (SASL/Snappy) | Document |

## Target formats

- **Databases**: Oracle, PostgreSQL, MSSQL, MongoDB, Couchbase (supporting `R2R`, `D2D`, `R2D`, and `D2R` cross-model mapping)
- **Object Storage**: **Amazon S3 / MinIO / S3-compatible** (pure-Rust AWS SigV4 `PutObject`, Snappy **Apache Parquet** & JSONL CDC batches)
- **Lakehouse**: **Apache Iceberg** backed by **Apache Polaris REST Catalog** (OAuth2 `client_credentials`, auto-create namespaces/tables, S3 Parquet/manifest upload, Iceberg v2 atomic snapshot commits)
- **Streaming**: **Apache Kafka** (pure-Rust `rskafka` batch producer with Snappy compression & SASL Plain auth)

## Connector versions and drivers

| Connector | Supported Engine Versions | Rust Driver / Protocol | Role |
|---|---|---|---|
| **Oracle** | `11g R2`, `12c`, `19c`, `21c`, `23ai` | `oracle-rs 0.1.7` (LogMiner `V$LOGMNR_CONTENTS` + `MERGE`) | Source & Target |
| **PostgreSQL** | `12` – `17` *(live-tested on `16-alpine`)* | `tokio-postgres 0.7`, `pgoutput` / `test_decoding` WAL | Source & Target |
| **MSSQL** | `2016`, `2017`, `2019`, `2022` | `tiberius 0.13` (TDS 7.3 / 8.0, native CDC + `MERGE`) | Source & Target |
| **MongoDB** | `5.0`, `6.0`, `7.0`, `8.0` | `mongodb 3.11`, `bson 3.1` (`local.oplog.rs`) | Source & Target |
| **Couchbase** | `6.5+`, `7.x` | `couchbase 1.1.2` + custom Binary DCP (Snappy/XATTR) | Source & Target |
| **Amazon S3 / S3-Compatible** | AWS S3, SeaweedFS *(live-tested)*, MinIO, Ceph, R2 | Pure-Rust AWS SigV4 + `parquet 59.3.3` / JSONL | Source & Target |
| **Apache Iceberg / Polaris** | Iceberg Spec `v2`, Polaris REST Catalog `/v1` | `reqwest 0.13` (OAuth2 + REST Catalog) + S3 Parquet | Source & Target |
| **Apache Kafka** | `2.8+`, `3.x` | `rskafka 0.6` (Snappy + SASL Plain) | Source & Target |

The driver versions above refer to [workspace dependencies](../Cargo.toml). Check [Cargo.lock](../Cargo.lock) for the exact resolved versions. Use the [integration fixtures](initial-copy-tests.md) to test your version and permissions.

## Kafka transport

Kafka sources and targets require `tls.enabled = true` for SASL/PLAIN. Configure both username and password. The client verifies server certificates and rejects `danger_accept_invalid_certs`. A custom `ca_cert_path` replaces public roots. For mutual TLS supply both `client_cert_path` and `client_key_path`. Unauthenticated plaintext remains available for private test brokers. Initial broker discovery times out after 15 seconds. This limit only applies during connection setup.

See [Kafka partition assignment](pipeline-operations.md#kafka-workers) for multiple workers and [credential refresh](console-security.md#managed-connector-refresh) for managed jobs.

## Delivery and replay

For PostgreSQL logical replication, choose a dedicated slot and publication. Review [initial copy prerequisites](recovery.md#initial-copy-and-recovery) for PostgreSQL, SQL Server, Oracle, MongoDB and Couchbase. For object storage, preserve object identities and inspect the checkpoint before scheduling a replay.

PostgreSQL transaction receipts and [native target receipts](enterprise-controls.md#native-destination-receipts) have different prerequisites. For Kafka, Couchbase, S3 and Iceberg, plan how to [review an ambiguous write](enterprise-controls.md#guard-cdc-deliveries) before restarting a guarded job.
