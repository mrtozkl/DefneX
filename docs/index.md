# DefneX documentation

Replicate your first PostgreSQL change in the web console or from the command line. Map two tables, follow an order to its destination and resume after a restart.

[Start in the web console](console-quickstart.md) · [Use the CLI](quickstart.md) · [Explore connectors](connectors.md)

## Get started

- [Web console quickstart](console-quickstart.md) — Follow screenshots to connect PostgreSQL, map orders, start a pipeline and verify a change after a restart.
- [PostgreSQL CLI quickstart](quickstart.md) — Capture an insert and an update, restart a worker and inspect its checkpoint with the CLI and Docker.
- [Architecture](architecture.md) — Follow a change from the source log to the destination and learn where DefneX saves progress.

## Build pipelines

- [Web console guide](console.md) — Find the right screen for connections, masking, worker history, retention, backups and Kubernetes export.
- [Connectors](connectors.md) — Compare PostgreSQL, Oracle, SQL Server, MongoDB, Couchbase, Apache Kafka, S3, MinIO and Apache Iceberg.
- [Pipeline operations](pipeline-operations.md) — Schedule jobs, set rate limits, resume a snapshot, assign Kafka partitions and compare rows.
- [Synthetic data](synthetic-data.md) — Generate related PostgreSQL and Oracle tables with constraints, masking rules and privacy controls.
- [CLI reference](cli.md) — Choose between a pipeline and a workspace, inspect checkpoints and find management commands.

## Data integrity

- [Restart and initial copy](recovery.md) — Check source prerequisites and recover from interrupted snapshots or missing log positions.
- [Transactions and dead letters](transaction-recovery.md) — Buffer large PostgreSQL transactions, verify receipts and review encrypted dead letters.
- [Delivery controls](enterprise-controls.md) — Compare data, guard target writes, review schema changes and prevent stale workers from writing.
- [Troubleshooting](troubleshooting.md) — Investigate stalled jobs, Kafka authentication, uncertain writes, storage pressure and replication lag.

## Deploy and operate

- [Management PostgreSQL](management.md) — Choose where workspace state lives and migrate existing file checkpoints.
- [Docker and Helm](metadata-deployment.md) — Deploy a dedicated PostgreSQL service or connect DefneX to an existing management database.
- [Workers and log retention](metadata-operations.md) — Operate workers, roll back configuration, archive logs to S3 or MinIO and manage retention holds.
- [Monitoring and alerts](observability.md) — Inspect Prometheus metrics, use Grafana dashboards and route alerts with Alertmanager.
- [Backup and restore](metadata-backup.md) — Create and verify a logical management backup, then restore it into an empty database.
- [Failover and recovery](metadata-resilience.md) — Plan point-in-time recovery with pgBackRest and exercise PostgreSQL failover on Kubernetes.
- [Upgrades](upgrades.md) — Check compatibility, prepare a rollback and update binary, Docker or Helm installations.

## Security and access

- [Roles and permissions](permissions.md) — Assign console roles, map LDAP groups to permissions and inspect the operation audit log.
- [Sessions and secrets](console-security.md) — Manage login policy, session revocation, secret providers and credential rotation.
- [Audit forwarding](siem.md) — Configure signed HTTPS audit delivery, verify receiver behavior and recover after an outage.
- [Release security](release-security.md) — Check software bills of materials, security scans and release signatures.

## Project

- [Build and test](development.md) — Find the Rust crates, run local tests, build the documentation and prepare a contribution.
- [Clean installation](clean-install.md) — Exercise real database connectors, fault injection and long-running PostgreSQL checks on disposable services.
- [Initial copy tests](initial-copy-tests.md) — Reproduce snapshot handoffs and restart tests using disposable database instances.
- [Maintainer guide](maintainers.md) — Review pull requests, configure repository rules and prepare a release.
