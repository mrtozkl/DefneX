# Defnex CDC

**Defnex** is a high-performance, standalone Rust Change Data Capture (CDC) and mini-batch replication engine with durable checkpointing, cross-model schema mapping, a built-in Web Control UI, Prometheus observability, and Kubernetes/Helm multi-pod deployment support.

![Defnex Control UI](docs/ui-preview.png)

### Enterprise Authentication (Local + LDAP / Active Directory)
Launch `defnex ui --auth-enabled` with local credentials (`DEFNEX_UI_USER` / `DEFNEX_UI_PASSWORD`) and/or LDAP (`DEFNEX_LDAP_URL`, `DEFNEX_LDAP_BIND_DN_TEMPLATE`). Authenticated sessions display the active user & provider badge and a `Sign Out` button in the header.

![Defnex Login UI](docs/ui-login.png)

---

## Supported Engines

### CDC Sources (Native Change Data Capture)
| Engine | Native CDC Mechanism | Data Model |
|---|---|---|
| **Oracle** | LogMiner (`V$LOGMNR_CONTENTS`) + `SQL_REDO` parser (pure Rust via `oracle-rs`) | Relational |
| **PostgreSQL** | Logical Replication WAL (`pgoutput` / `test_decoding` + `StandbyStatusUpdate`) | Relational |
| **MSSQL** | SQL Server CDC (`tiberius` polling + LSN tracking) | Relational |
| **MongoDB** | Oplog (`local.oplog.rs` tailable cursor) | Document |
| **Couchbase** | Custom async Memcached Binary DCP client (with Snappy & XATTR support) | Document |
| **Amazon S3 / MinIO** | Incremental `ListObjectsV2` + `GetObject` (Parquet & JSONL, AWS SigV4) | Document |
| **Apache Iceberg (Polaris)** | Polaris REST Catalog snapshot polling + S3 Parquet/JSONL reading | Relational |
| **Apache Kafka** | Pure-Rust `rskafka` partition-offset polling (SASL/Snappy) | Document |

### Targets (Any-to-Any + Lakehouse & Streaming Sinks)
- **Databases**: Oracle, PostgreSQL, MSSQL, MongoDB, Couchbase (supporting `R2R`, `D2D`, `R2D`, and `D2R` cross-model mapping)
- **Object Storage**: **Amazon S3 / MinIO / S3-compatible** (pure-Rust AWS SigV4 `PutObject`, Snappy **Apache Parquet** & JSONL CDC batches)
- **Lakehouse**: **Apache Iceberg** backed by **Apache Polaris REST Catalog** (OAuth2 `client_credentials`, auto-create namespaces/tables, S3 Parquet/manifest upload, Iceberg v2 atomic snapshot commits)
- **Streaming**: **Apache Kafka** (pure-Rust `rskafka` batch producer with Snappy compression & SASL Plain auth)

### Supported Connector Versions & Drivers

| Connector | Supported Engine Versions | Rust Driver / Protocol | Role |
|---|---|---|---|
| **Oracle** | `11g R2`, `12c`, `19c`, `21c`, `23ai` | `oracle-rs 0.1.7` (LogMiner `V$LOGMNR_CONTENTS` + `MERGE`) | Source & Target |
| **PostgreSQL** | `12` – `17` *(live-tested on `16-alpine`)* | `tokio-postgres 0.7`, `pgoutput` / `test_decoding` WAL | Source & Target |
| **MSSQL** | `2016`, `2017`, `2019`, `2022` | `tiberius 0.13` (TDS 7.3 / 8.0, native CDC + `MERGE`) | Source & Target |
| **MongoDB** | `5.0`, `6.0`, `7.0`, `8.0` | `mongodb 3.11`, `bson 2.15` (`local.oplog.rs`) | Source & Target |
| **Couchbase** | `6.5+`, `7.x` | `couchbase 1.1.2` + custom Binary DCP (Snappy/XATTR) | Source & Target |
| **Amazon S3 / S3-Compatible** | AWS S3, SeaweedFS *(live-tested)*, MinIO, Ceph, R2 | Pure-Rust AWS SigV4 + `parquet 54.3.1` / JSONL | Source & Target |
| **Apache Iceberg / Polaris** | Iceberg Spec `v2`, Polaris REST Catalog `/v1` | `reqwest 0.13` (OAuth2 + REST Catalog) + S3 Parquet | Source & Target |
| **Apache Kafka** | `2.8+`, `3.x` | `rskafka 0.6` (Snappy + SASL Plain) | Source & Target |

---

## Key Features

- **Checkpointed Mini-Batch Engine**: Configurable `batch_size`, `batch_timeout_ms`, and `max_batch_bytes` with strict `apply_batch -> checkpoint save (atomic .bak + CRC32) -> source ack` ordering for zero-loss resume.
- **On-The-Fly Data Masking**: Per-column / nested dot-path masking during replication (`null`, `redact`, `hash_sha256` with optional salt, `partial`, and `email` strategies) across all relational, document, S3, and Iceberg targets.
- **Multi-Database & Multi-Job Control Plane (`defnex ui`)**:
  - Define **N databases**, **N table/collection mappings**, and **N independent replication jobs** from a single Web UI.
  - Start/stop jobs independently, inspect/reset checkpoints, and view live Prometheus metrics.
- **Strict Secret Separation**:
  - Passwords, S3 keys, and Polaris client secrets are never written to `ConfigMap`s or `pipeline.toml` / `defnex.toml`.
  - Uses `${VAR}`, `${VAR:-default}`, and `${file:/path}` interpolation, backed locally by `secrets.env` and in Kubernetes by `Secret`s.
- **Kubernetes & Helm Multi-Pod Architecture (`charts/defnex`)**:
  - Each enabled replication job runs in its **own independent Pod** (`Deployment` + `PVC` for checkpoints + `ConfigMap` + `Service`).
  - Shared `Secret` for database/lakehouse credentials.
- **Prometheus Observability (`/metrics`)**:
  - Exposes `defnex_pipeline_up`, `defnex_batches_committed_total`, `defnex_events_applied_total`, `defnex_upserts_total`, `defnex_deletes_total`, `defnex_batch_errors_total`, and batch duration metrics on both `defnex ui` and `defnex run --metrics-bind 0.0.0.0:9090`.
  - Includes `prometheus.io/scrape` annotations and an optional `ServiceMonitor` for Prometheus Operator.

---

## Workspace Structure

```text
├── crates/
│   ├── replicator-core/        # Canonical CDC models, SchemaMapper, Config, Secrets, WorkspaceConfig
│   ├── replicator-engine/      # BatchAccumulator, FileCheckpointStore, PipelineRunner, Prometheus Metrics
│   ├── replicator-connectors/  # Oracle, Postgres, MSSQL, MongoDB, Couchbase, S3, Iceberg/Polaris
│   ├── replicator-cli/         # `defnex` binary, CLI subcommands, Axum Web Control UI
│   └── replicator-tests/       # Protocol decoders, 25-pair matrix, checkpoint/resume, benchmarks
├── charts/defnex/              # Helm chart (Control Plane UI + per-job independent worker Pods)
└── Dockerfile                  # Multi-stage production container image
```

---

## Quick Start

### 1. Build Release Binary
```bash
cargo build --release --bin defnex
```

### 2. Launch the Web Control UI
```bash
./target/release/defnex ui --config defnex.toml --secrets secrets.env --bind 0.0.0.0:8080
```
Open `http://127.0.0.1:8080` to configure databases, table mappings, replication jobs, inspect `/metrics`, and export Kubernetes YAML manifests.

### 3. Run a Single Job (Headless / Worker Pod Mode)
```bash
./target/release/defnex run --workspace defnex.toml --job orders-sync --secrets secrets.env --metrics-bind 0.0.0.0:9090
```

### 4. Export Kubernetes Manifests
```bash
./target/release/defnex export-k8s --workspace defnex.toml --secrets secrets.env --namespace defnex > k8s-manifests.yaml
```

### 5. Deploy with Helm
```bash
helm install defnex ./charts/defnex --namespace defnex --create-namespace
```

---

## Testing & Benchmarks

```bash
# Clippy check
cargo clippy --workspace --all-targets -- -D warnings

# Run all unit & integration tests
cargo test --workspace

# Run mini-batch pipeline benchmarks
cargo bench -p replicator-tests --bench pipeline_bench
```

---

## License
Dual-licensed under `MIT OR Apache-2.0`.
