# Defnex CDC

[![CI](https://github.com/mrtozkl/DefneX/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mrtozkl/DefneX/actions/workflows/ci.yml)

**Defnex** is a high-performance, standalone Rust Change Data Capture (CDC) and mini-batch replication engine with durable checkpointing, cross-model schema mapping, a built-in Web Control UI, Prometheus observability, and Kubernetes/Helm multi-pod deployment support.

![Defnex Control UI](docs/ui-preview.png)

[Dark theme](docs/ui-dark.png) · [Mobile layout](docs/ui-mobile.png)

### Enterprise Authentication (Local + LDAP / Active Directory)
Launch `defnex ui --auth-enabled` with local credentials (`DEFNEX_UI_USER` / `DEFNEX_UI_PASSWORD`) and/or LDAP (`DEFNEX_LDAP_URL`, `DEFNEX_LDAP_BIND_DN_TEMPLATE`). The sidebar shows the current user, provider and sign-out control.

![Defnex Login UI](docs/ui-login.png)

#### Console roles and audit

Set `DEFNEX_UI_ROLES` to a JSON object keyed by the exact provider and login name. For example, `{"local:admin":"admin","ldap:deniz":"operator","ldap:ada":"viewer"}`. Restart the UI after changing assignments. Only the configured local login and identities authenticated by the configured directory can sign in.

| Role | Access |
| --- | --- |
| viewer | Read pipeline status, connection names and engines, mapping names, metrics and checkpoints |
| operator | Viewer permissions plus start and stop |
| admin | Operator permissions plus configuration, validation, checkpoint reset and Kubernetes export |

The configured local account remains an administrator by default. **LDAP users now default to viewer.** Assign any LDAP operators and administrators before rolling out the upgrade. Authentication disabled retains anonymous administrator access for local use. Role mappings require authentication. With no `DEFNEX_SESSION_SECRET`, the UI generates a temporary key at startup, so restarting requires signing in again. Configure a stable private value to retain sessions across restarts. Downgrading restores the former uniform permissions.

[Operator view](docs/ui-operator.png)

The UI records authenticated and anonymous-mode attempts to save the workspace, control a worker, reset a checkpoint or export a deployment. JSON lines include epoch milliseconds, actor, provider, role, action, optional job ID, HTTP status and outcome. A successful start or stop means the request was accepted. Inspect worker status for its eventual result.

By default, look for `defnex.audit` in stderr. To keep a local journal, set `DEFNEX_AUDIT_PATH` to a dedicated file in an existing writable directory, separate from workspace, secret and checkpoint files. Use one file per process. `DEFNEX_AUDIT_MAX_BYTES` defaults to 10485760. One previous file with suffix `.1` is retained. Forward logs for longer retention. Startup fails if the file cannot be opened. Runtime write errors fall back to stderr. To inspect recent entries on Windows use `Get-Content $env:DEFNEX_AUDIT_PATH -Tail 20 | ConvertFrom-Json`.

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

- **Checkpointed Mini-Batch Engine**: Configurable `batch_size`, `batch_timeout_ms`, and `max_batch_bytes` with `apply_batch -> checkpoint save (atomic .bak + CRC32) -> source ack` ordering.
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

## Upgrading an existing installation

Run the candidate binary's `upgrade-check` command before changing the service or image. See [compatibility checks, backups and rollback](docs/upgrades.md) for binary, Docker and Helm deployments.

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

**Operating the console**

1. Add endpoints under **Connections** and define the source, target and mappings under **Pipelines**. Apply edits to the workspace, then validate and save them. The sample workspace must be saved before a first run.
2. Select a pipeline on the **Overview** map to isolate its route. Click its name for errors, mappings and the saved checkpoint. A stop request keeps the pipeline in `stopping` until the worker exits. Wait for shutdown before changing its configuration or resetting progress.
3. **Metrics** shows the latest run of each worker started by this UI process. The chart samples changes in applied-event counts while the tab is visible. Prometheus counters cover all runs since process startup. Separately deployed workers expose their own metrics endpoints.
4. Under **Deployment**, generate YAML explicitly. The output includes a Kubernetes Secret. Treat the exported file and clipboard as sensitive.

The UI is bundled into the Rust binary. No JavaScript build step or external asset service is required. Screenshots use synthetic data.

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

Set `workspace.jobs[].enabled: false` to pause a worker. Helm keeps its checkpoint claim while the job remains in the list. The chart marks UI and worker checkpoint claims for retention. Deploy the retention annotation before removing jobs and back up checkpoints independently. The job's `target_options.auto_create_target: false` disables automatic target creation. For Kafka, set `hosts` and `kafka_topic` on the database and `source_options.partitions: [0, 1, 3]` on the job. Omitting partitions selects only partition zero. See the [pipeline editor](docs/ui-partitions.png).

#### Worker alerts

For Prometheus Operator, enable both `prometheus.serviceMonitor.enabled` and `prometheus.alerts.enabled`. Both default to false. Set their respective `additionalLabels` to match your Prometheus selectors. Verify that worker samples have the expected `namespace` and `service` labels. The rules cover chart workers, excluding jobs started in the UI. When supplying `workspace.rawToml`, keep the chart job list and modes in sync with it.

- **DefnexWorkerUnavailable** fires when a continuous worker has no running pipeline for `unavailableFor` (default 5m). Check the pod, scrape discovery and job logs. A healthy idle worker stays clear. Jobs with `engine.snapshot_mode: initial_only` skip this alert.
- **DefnexBatchErrors** and **DefnexDeadLetterRecords** report counter increases over `window` (default 10m). Errors before the first successful scrape may be missed. Configure `engine.dlq.enabled` and `engine.dlq.path` on persistent storage to retain rejected records. Review them before replaying.

Route notifications in your existing Alertmanager. Installing the chart alone sends no messages.

---

## Restart and recovery

Use a separate checkpoint path for each pipeline. A restart checks the pipeline ID and source engine. If the destination commits before a crash but the checkpoint has not been saved, a batch can replay. Use idempotent writes or deduplicate at the destination.

- **Kafka** restores partition offsets for the configured topic. Changing the topic requires a separate checkpoint.
- **S3** expects immutable objects with increasing keys. A partial object has a one-based `record_offset`. The reader reopens it, skips the committed rows, then lists later keys. Older checkpoints lack this offset and resume after the saved key. If an older run stopped mid-object, reconcile that object with the destination before upgrading.
- **Iceberg** tracks the snapshot and row offset for each table in catalog order. Keep the checkpointed snapshot and its files available. The reader supports Defnex JSON manifests containing a single `data_file`. Missing history and unsupported manifests stop the job.
- **Initial scans** are available for the sources listed in [Initial copy and recovery](#initial-copy-and-recovery). Set `snapshot_mode = "initial_and_cdc"` or `"initial_only"` under `[engine]` (or `[jobs.engine]` in a workspace). Other sources use the default `"cdc_only"`. A scan publishes a checkpoint only at clean completion. Interrupted or batch-limited scans can replay from the beginning. A completed `initial_only` job with a checkpoint exits on restart.
- **Dead letter queue** files contain original events. When enabled, the engine syncs a failed batch to disk before advancing the checkpoint. Track these events with `defnex_dlq_records_total`. Applied-event counters reflect the target writer's result.

### Visual column mapping

1. Save the source and target connections. As an administrator, open a new or stopped pipeline and scroll to [Mappings](docs/ui-mapping.png).
2. Choose a source schema and table. DefneX loads the columns and primary key, suggests a target with the same name and matches columns by name. Exact matches take precedence over unique case-insensitive matches.
3. Pick another target table or edit individual rows. Click a field to browse, type to filter or enter a new target name. Review the key checkboxes and choose a mask per target column. **Auto-map** fills missing rows and keeps manual target choices and masks.
4. For a relational target, enable **Only copy listed columns** to restrict the copy. Select **Apply changes**, then **Save changes**.

For [wide tables](docs/ui-wide-mapping.png), select **Full screen** to keep the table names and controls above a scrolling list. Search matches source and target names. Filter by unmatched columns, type warnings, edits, masks or primary keys. Type warnings flag conversions between known type families. Check precision, length and database-specific conversions separately.

Use **Bulk mask** to select individual rows or **Select results** to include every filtered match, including rows outside the viewport. Review the count before applying a strategy. Changing the filter or search clears the selection. **Apply changes** validates the entire mapping and brings a conflicting row into view.

The console uses the saved account's metadata access for PostgreSQL, SQL Server and Oracle. MongoDB lists collections in the configured database and exposes `_id` and top-level fields declared in the collection's JSON schema. DefneX does not sample documents. Enter names manually for other connectors or when catalog access is unavailable.

### Initial copy and recovery

Use the [Start mode selector](docs/ui-initial-copy.png) on a stopped or new pipeline. Keep `cdc_only` for existing CDC jobs. For a new copy use a fresh checkpoint and an empty or reconciled target that can safely replay writes by key. Changing the mode with an existing checkpoint resumes that checkpoint. Keep mappings and source schemas stable through the handoff.

**Oracle** reads all mapped tables in primary key order at one flashback SCN. Use ordinary unquoted names and supply a source schema per mapping or one entry in `schemas`. Match the CDC schema and table filters to the mappings. Grant access to table data, primary key metadata, flashback queries, `V$DATABASE`, [GV$TRANSACTION](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/V-TRANSACTION.html) and LogMiner. Enable supplemental logging. Retain undo for the scan and redo from the oldest open transaction through restart. Resumed mining buffers open transactions and emits committed changes only. Verify capacity for long-running transactions. An unavailable SCN or a reported gap stops replication.

**SQL Server** requires CDC, a working capture job, `ALLOW_SNAPSHOT_ISOLATION ON`, and read access to the source tables and CDC metadata. Select one capture instance per table with all key columns captured. The scan samples the [captured high LSN](https://learn.microsoft.com/en-us/sql/relational-databases/system-functions/sys-fn-cdc-get-max-lsn-transact-sql?view=sql-server-ver16) before reading the tables in one snapshot transaction. Asynchronous capture can replay changes already visible in that snapshot. Use an idempotent upsert target and allow CDC to catch up before comparing data. Keep CDC history for the full scan and downtime. An expired checkpoint stops the job.

**Couchbase** supports the default scope and collection for initial copy. Leave the filters empty or use `_default`. Provide access to cluster configuration, DCP and `STAT vbucket-seqno` on every active KV node. The backfill uses an independent visible sequence number for each vBucket. There is no global point-in-time view across vBuckets. The checkpoint includes empty vBuckets. Lost history, an incomplete stream or a changed UUID during backfill invalidates the copy. Reconcile the target before starting over after a rollback.

See [disposable live test fixtures](docs/initial-copy-tests.md) to reproduce these three handoffs.

MongoDB requires a replica set (5.0+) with permission to read `local.oplog.rs` and the selected collections. Set `database` on the source and list unique unqualified `collections` (in a workspace use `jobs.source_options.collections`). Choose `initial_and_cdc` to continue after the copy. All selected collections are read in `_id` order at [one snapshot timestamp](https://www.mongodb.com/docs/manual/reference/read-concern-snapshot/). Keep collections stable and retain enough snapshot and oplog history for the scan. If the stored oplog timestamp or term is no longer present, reconcile the destination before using a new checkpoint.

To test on a disposable replica set, set `DEFNEX_TEST_MONGO` to its URI and run `cargo test -p replicator-connectors mongo_live_snapshot_and_resume -- --ignored`. The test creates and removes a uniquely named database.

PostgreSQL requires logical replication, permission to read the mapped tables, explicit source table names and non-null source key columns in `key_columns`. Specify the schema or use `public`. Use a dedicated slot and a publication covering the same tables and rows. The scan reads all mapped rows, including any rows excluded by publication filters. It uses a temporary logical slot in a read-only repeatable-read transaction. For ongoing CDC the configured persistent slot retains WAL during the scan. Provision space for both slots and monitor retained WAL after an interrupted job. The [PostgreSQL replication protocol](https://www.postgresql.org/docs/16/protocol-replication.html) describes the snapshot boundary. A standalone initial copy creates no persistent slot. Use a fresh initial-and-CDC job if continuous replication is needed later.

Kafka replays retained records from the earliest available offset through each configured partition's end captured at startup. An empty partition list selects partition 0. These boundaries are per partition. Later appends are read by CDC. As in streaming mode, null values advance the read offset without emitting a delete. Use an explicit `_cdc_op` of `DELETE` for a deletion. The reader fails if the saved next offset falls outside the retained range or a scan stalls before the captured end. Check topic retention and reconcile the destination before resetting. For records without a Kafka key or payload ID, the new generated identity combines topic, partition and offset. Reconcile older sequence-based destination keys before replaying or rolling back.

To test on a disposable broker, set `DEFNEX_TEST_KAFKA` to a broker address and run `cargo test -p replicator-connectors kafka_live_snapshot_and_resume -- --ignored`. The test creates a unique three-partition topic.

S3 lists pages until the first non-truncated page. Iceberg reads the available snapshot history once per table. These scans depend on immutable objects and do not lock the entire bucket or catalog. Empty object scans with no position are retried at the next start.

If an older S3 worker stopped mid-file, stop the worker and inspect its checkpoint. When replaying an entire object is safe for the destination, use the exact saved key. This advances the checkpoint sequence, preserves the previous file as `.bak` and schedules a read from row one. Already delivered rows can be duplicated. The command rejects checkpoints with a known partial offset.

```sh
defnex checkpoint inspect --path orders.json
defnex checkpoint replay-s3-object --path orders.json --key cdc/orders/batch_001.parquet --yes
```

## Testing & Benchmarks

```bash
# Clippy check
cargo clippy --workspace --all-targets -- -D warnings

# Run all unit & integration tests
cargo test --workspace

# Optional console smoke test with Node.js 22 and a local Chrome installation
cargo build --locked --bin defnex
npm install --prefix target/ui-check --no-save --ignore-scripts playwright-core@1.66.0
NODE_PATH="$PWD/target/ui-check/node_modules" node scripts/ui-smoke.cjs

# Optional live S3 restart test. Use a fresh, disposable Compose project.
docker compose -p defnex-test -f docker-compose.test.yml up -d --wait s3
curl -fsS -X PUT http://127.0.0.1:19000/defnex-lake
REPLICATOR_LIVE_S3_ENDPOINT=http://127.0.0.1:19000 REPLICATOR_LIVE_S3_BUCKET=defnex-lake \
  cargo test --locked -p replicator-tests --test live_containers live_s3_parquet_roundtrip_when_configured -- --exact --nocapture
docker compose -p defnex-test -f docker-compose.test.yml down -v

# Run mini-batch pipeline benchmarks
cargo bench -p replicator-tests --bench pipeline_bench
```

---

## Contributing

Start with the [contribution guide](CONTRIBUTING.md) for local checks, review expectations and release notes.
[Report a bug or propose a change](https://github.com/mrtozkl/DefneX/issues/new/choose).
See the [maintainer guide](docs/maintainers.md) for triage, merge rules and releases.

## License
Dual-licensed under `MIT OR Apache-2.0`.
