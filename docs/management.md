# Management PostgreSQL

Already signed in? Use the [managed console guide](console.md#manage-a-shared-workspace) to find worker history, schedules, log retention and backups. Adding a PostgreSQL connection in **Connections** creates a pipeline endpoint. The management database is configured on the server.

DefneX can run its own dedicated PostgreSQL service or use a separate managed PostgreSQL database. See [native MongoDB, SQL Server and Oracle receipts](enterprise-controls.md#native-destination-receipts) for automatic replay protection and [source WAL verification](enterprise-controls.md#verify-a-recent-source-snapshot) for recent historical comparisons. Schema version 12 stores [masking and approval policy](enterprise-controls.md#central-masking-and-dual-approval), [unresolved deliveries and schema contracts](enterprise-controls.md#guard-cdc-deliveries), reconciliation reports, job schedules, schema baselines, the audit delivery queue, session digests, login counters, backup operations, the workspace, run history, worker events, console audit, checkpoints, retention and cleanup policies, holds and external archive receipts. The UI and workspace workers use the latest committed revision. See [workspace operations and recovery](metadata-operations.md). Keep the local credential store, LLM profiles, audit fallback and DLQ files on protected storage. Use one database per DefneX installation, unique pipeline IDs and a direct PostgreSQL connection. Session locks require a stable backend for the entire run.

**Operations → Log retention** previews eligible audit events and finished runs. Automatic archiving is off until enabled. The initial policy keeps 90 days live. An optional [S3 or MinIO export](metadata-operations.md#copy-archives-to-s3-or-minio) writes verified gzip files. PostgreSQL keeps its archive copies by default. Optional [archive cleanup and holds](metadata-operations.md#clean-up-postgresql-archives-and-place-holds) control local deletion after a fresh check of the external object. Automatic cleanup starts disabled with a separate 90-day archive window. See [retention, alerts and restore checks](metadata-operations.md#configure-log-retention).

[Scheduled database backups](metadata-backup.md) use a separate S3 or MinIO destination and credentials. Use `defnex metadata backup run` to create a recovery point, `backup verify` to check it without the source database and `backup restore` to recover into an empty database. The optional Compose backup profile and Helm CronJob start disabled. With a dedicated agent, authenticated administrators can queue and monitor these operations in **Backups**. See [continuous WAL archiving, time recovery and PostgreSQL failover](metadata-resilience.md) for the optional pgBackRest and CloudNativePG deployments.

For a new install see [Compose and Helm setup](metadata-deployment.md). For a binary install set these **process environment variables** on the UI and every worker. The local workspace secrets file is for connector settings. The UI requires a [login provider and explicit permissions](permissions.md).

| Variable | Meaning |
|---|---|
| `DEFNEX_METADATA_HOST` | Dedicated PostgreSQL host |
| `DEFNEX_METADATA_PASSWORD` | Application role password, injected from a secret |
| `DEFNEX_METADATA_PORT` | Defaults to `5432` |
| `DEFNEX_METADATA_DATABASE`, `DEFNEX_METADATA_USER` | Both default to `defnex` |
| `DEFNEX_METADATA_TLS` | Defaults to `true` with certificate verification. The bundled private service sets `false` explicitly. |
| `DEFNEX_METADATA_CA_FILE` | Optional path to the CA certificate for TLS |

With all these variables unset, file mode remains the default. Partial settings, inaccessible databases and unsupported schema versions fail startup. Both `ui` and `run` apply migrations under a transaction lock. The login needs CONNECT and CREATE on the dedicated database. Verify startup and inspect a pipeline with the following commands.

```sh
defnex metadata init
defnex metadata checkpoint --job orders
defnex metadata history --job orders
```

History returns the 50 most recent runs. Active workers publish counters every five seconds. The Workers page can request a stop for a specific run. A PostgreSQL session lock blocks competing starts, UI resets and edits of that running job. An optional standby can take over after loss of that session. A target write already in flight may still commit and replay. To reject stale writers after takeover, enable [target fencing](enterprise-controls.md#fence-worker-writes) on managed PostgreSQL destinations. For a stopped PostgreSQL pair, [compare mapped content](enterprise-controls.md#compare-mapped-content) with `defnex metadata reconcile --job orders --content`.

Use the Helm chart for metadata-enabled Kubernetes installations. The standalone `export-k8s` manifests omit the metadata connection. Supply the same environment and Secret references before starting any exported workers.

## Migrate file checkpoints

1. Stop **all** writers, disable auto-start and preserve the workspace, secrets, primary checkpoints and backups. Use [upgrade-check](upgrades.md) to verify the original files. Confirm the same source and target identities. Keep the job IDs unchanged.
2. Configure the management database and run `defnex metadata init`. Before the first managed run, import each existing cursor from the actual worker volume, for example `defnex metadata import --job orders --path /var/lib/defnex/orders.json`. Specify a validated backup explicitly if necessary. Compare `defnex metadata checkpoint --job orders` with `defnex checkpoint inspect --path /var/lib/defnex/orders.json`. An import verifies the version, CRC and job ID. It leaves files unchanged and refuses to replace an existing pipeline.
3. Enable metadata on every process, then start one owner per job. A new registration with a visible primary or backup checkpoint refuses to start until migrated. A worker cannot detect files on other volumes. Never mix file and database owners. Keep the configured checkpoint path for compatibility. All subsequent progress and UI resets use PostgreSQL exclusively. The file-only `checkpoint` and `upgrade-check` commands do not inspect PostgreSQL.
4. For rollback, stop writers and back up PostgreSQL. Before any new progress you can restore the original file installation. After progress, export the latest central checkpoint for each stopped job as UTF-8 JSON without a BOM to a **new** file, validate it with `defnex checkpoint inspect`, and reconcile the destination before pointing the file configuration at it. A `null` result means no checkpoint exists. Do not resume from an outdated local backup.
