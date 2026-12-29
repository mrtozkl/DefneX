# DefneX — Change data capture and database replication in Rust

[![CI](https://github.com/mrtozkl/DefneX/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mrtozkl/DefneX/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/Rust-2021-934c24)](Cargo.toml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-086c68)](Cargo.toml)

DefneX is a Rust **change data capture (CDC)** engine for copying existing data and streaming changes between databases, Apache Kafka, object storage and Apache Iceberg. Run it as a standalone worker or manage pipelines in the built-in web console.

[Documentation site](https://mrtozkl.github.io/DefneX/) · [Web console quickstart](docs/console-quickstart.md) · [CLI quickstart](docs/quickstart.md) · [Guide index](docs/index.md) · [Connectors](docs/connectors.md) · [Contributing](CONTRIBUTING.md)

## Quick start

For Linux AMD64, download the [signed release](https://github.com/mrtozkl/DefneX/releases/latest) and [verify the executable or Docker image](docs/release-security.md#signed-artifacts) before use.

**Already have a console?** Follow the [illustrated PostgreSQL walkthrough](docs/console-quickstart.md). Use **Connections → New connection** and **Pipelines → New pipeline** to map two tables, then start the pipeline and inspect its checkpoint.

For a local console, use stable Rust and a native build toolchain. Run these commands from the repository root.

```bash
cargo build --release --locked --bin defnex
read -rsp 'Console password: ' DEFNEX_UI_PASSWORD && printf '\n'
export DEFNEX_UI_PASSWORD DEFNEX_UI_USER=admin
export DEFNEX_UI_ROLES='{"local:admin":"admin"}'
./target/release/defnex ui --auth-enabled --config defnex.toml --secrets secrets.env --bind 127.0.0.1:8080
```

Open [localhost:8080](http://127.0.0.1:8080). Choose **Local account** and sign in as **admin** with the password you just entered. DefneX 0.2.0 requires both a login and an explicit [role assignment](docs/permissions.md), including on loopback. For a v0.1.0 installation, follow the [0.2.0 upgrade steps](docs/upgrades.md#upgrade-to-020) before switching the UI and workers.

For a terminal walkthrough of the same order and restart, use the [Docker and CLI tutorial](docs/quickstart.md) and [CLI reference](docs/cli.md).

![DefneX web console with a replication pipeline map and worker status](docs/ui-preview.png)

[Console guide](docs/console.md) · [Managed console operations](docs/console.md#manage-a-shared-workspace) · [Dark theme](docs/ui-dark.png) · [Mobile layout](docs/ui-mobile.png)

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
| Connect a database and run my first pipeline in the UI | [Web console quickstart](docs/console-quickstart.md) |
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

DefneX is available under your choice of the [MIT License](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE), as declared in [Cargo.toml](Cargo.toml).
