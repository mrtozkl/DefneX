# DefneX — Change data capture and database replication in Rust

[![CI](https://github.com/mrtozkl/DefneX/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mrtozkl/DefneX/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/Rust-2021-934c24)](Cargo.toml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-086c68)](Cargo.toml)

DefneX is a Rust **change data capture (CDC)** engine for copying existing data and streaming changes between databases, Apache Kafka, object storage and Apache Iceberg. Run it as a standalone worker or manage pipelines in the built-in web console.

[Documentation site](https://mrtozkl.github.io/DefneX/) · [Guide index](docs/index.md) · [PostgreSQL quickstart](docs/quickstart.md) · [Connectors](docs/connectors.md) · [CLI reference](docs/cli.md) · [Contributing](CONTRIBUTING.md)

## Quick start

From the repository root, use stable Rust and a native build toolchain. Launch the console on the local machine.

```sh
cargo build --release --locked --bin defnex
./target/release/defnex ui --config defnex.toml --secrets secrets.env --bind 127.0.0.1:8080
```

Open [localhost:8080](http://127.0.0.1:8080). Add connections, map tables, then validate and save the workspace before starting a job. Keep the unauthenticated console local. [Configure access controls](docs/console-security.md) before sharing it.

For a reproducible first run, follow the [PostgreSQL CDC tutorial](docs/quickstart.md). It uses one Docker container and verifies that a worker resumes after a restart.

![DefneX web console with a replication pipeline map and worker status](docs/ui-preview.png)

[Console walkthrough](docs/console.md) · [Dark theme](docs/ui-dark.png) · [Mobile layout](docs/ui-mobile.png)

## Supported engines

| Source and target | How DefneX reads changes |
| --- | --- |
| PostgreSQL | Logical replication with `pgoutput` or `test_decoding` |
| Oracle Database | LogMiner and commit positions |
| Microsoft SQL Server | CDC capture tables and log sequence numbers |
| MongoDB and Couchbase | Replica set oplog and Database Change Protocol (DCP), respectively |
| Apache Kafka | Topic partitions and offsets |
| Amazon S3 and MinIO | Incremental object listing with Parquet or JSONL |
| Apache Iceberg | Snapshot polling through the Apache Polaris REST catalog |

See the [connector matrix](docs/connectors.md) for drivers, target formats and version notes. Review [snapshot prerequisites](docs/recovery.md#initial-copy-and-recovery) for each source.

## How it works

A worker reads changes, applies mappings and masks, writes a batch, saves its checkpoint and then acknowledges the source. A crash after the destination commits can cause replay. Review [transaction receipts and delivery guards](docs/enterprise-controls.md) before relying on automatic recovery.

| I want to… | Guide |
| --- | --- |
| Map columns or mask fields | [Visual column mapping](docs/console.md#visual-column-mapping) |
| Copy existing tables and stream changes | [Initial copy and recovery](docs/recovery.md#initial-copy-and-recovery) |
| Schedule jobs or distribute Kafka partitions | [Pipeline operations](docs/pipeline-operations.md) |
| Deploy with Docker Compose or Helm | [Deployment](docs/metadata-deployment.md) |
| Manage workers and archive logs to S3 or MinIO | [Management PostgreSQL](docs/management.md) and [retention](docs/metadata-operations.md#configure-log-retention) |
| Configure LDAP, OIDC or secret providers | [Permissions](docs/permissions.md), [OIDC](docs/enterprise-controls.md#oidc-sign-in-with-mandatory-mfa) and [credentials](docs/console-security.md) |
| Monitor lag and recover failed writes | [Prometheus and Grafana](docs/observability.md) and [troubleshooting](docs/troubleshooting.md) |
| Generate synthetic PostgreSQL and Oracle datasets | [Synthetic data](docs/synthetic-data.md) |
| Upgrade an existing installation | [Compatibility and rollback](docs/upgrades.md) |

## Contributing

Read the [contribution guide](CONTRIBUTING.md), run the [tests and benchmarks](docs/development.md) or [open an issue](https://github.com/mrtozkl/DefneX/issues/new/choose). The [enterprise checklist](ENTERPRISE-TODO.md) tracks completed checks and outstanding deployment validation.

## License

Dual-licensed under `MIT OR Apache-2.0` as declared in [Cargo.toml](Cargo.toml).
