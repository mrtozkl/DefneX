# Back up and restore management PostgreSQL

The optional backup job writes a compressed PostgreSQL custom dump of the `defnex` schema to S3 or MinIO. It covers workspace revisions, checkpoints, worker history, live and archived logs, export receipts, policies and holds. It runs independently of log export and starts disabled. Authenticated users can queue a backup in the console when the dedicated agent is running. The agent owns storage credentials and runs the PostgreSQL tools.

Keep separate copies of roles and grants, local secrets and configuration, DLQ files, external log objects and source and destination data. A schema dump captures a recovery point. See the [physical backup and failover guide](metadata-resilience.md) for continuous WAL archiving and point-in-time recovery.

## Back up and verify in the browser

If the [backup agent and permissions](#backups-in-the-console) are configured, use **Operations → Backups**. The example shows a test recovery database.

1. Check **Management PostgreSQL**. Wait for **Ready**. If you see **Agent offline**, the history is still available. Ask the operator to check the dedicated agent.
2. Choose **Back up now** and note the queued operation number. Under **Backup and recovery history**, select **Backups** and wait for that operation to show **Succeeded**. Check **Latest backup** and **Compressed size**.
3. Choose **Verify** beside the successful backup. Select **Verification** in the history filter and check the new operation for **Succeeded**. Verification checks the stored dump. Test an isolated restore separately.
4. For a planned [restore drill](#restore-into-an-isolated-database), check **Recovery database** against the approved empty, isolated destination. Return to **Backups** in the filter, choose **Restore** on the verified backup and enter the displayed database name exactly. Select **Review restore**. Only confirm **Restore backup** after checking the destination again.
5. Select **Restores** and inspect the result. If it says **Interrupted**, check the destination before retrying. Keep recovered workers disconnected until the [post-restore checks](#restore-into-an-isolated-database) are complete.

![Ready backup agent with a successful backup and actions to verify or restore it](ui-managed-backups.png)

## Configure the backup job

1. Initialize the management database through the [normal deployment](metadata-deployment.md). Supply the same `DEFNEX_METADATA_*` connection settings to the backup process. Use one TCP endpoint and a direct session. A run checks the existing schema without applying migrations. The bundled deployment uses PostgreSQL 16. For a binary installation, put matching PostgreSQL 16 or newer client tools on PATH or set `DEFNEX_PG_BIN` to their absolute directory. Use clients compatible with the server and the dump.
2. Allocate protected, writable temporary space. A backup or verification needs space for the compressed dump. A restore also stages the decoded SQL. The maximum compressed size is 512 GiB. Each PostgreSQL tool has a two-hour timeout. With TLS enabled, libpq uses `verify-full` and the configured CA or system roots. See [PostgreSQL connection parameters](https://www.postgresql.org/docs/16/libpq-connect.html).
3. Create a private bucket or prefix dedicated to this installation's database backups. Configure encryption, access restrictions and lifecycle policies on the storage service. Issue separate backup credentials for conditional PUT and GET. Recovery needs GET only. Inject credentials from a secret store. The backup process reads only the following S3 settings.

| Variable | Purpose |
| --- | --- |
| `DEFNEX_BACKUP_S3_BUCKET` | Required, existing bucket |
| `DEFNEX_BACKUP_S3_ACCESS_KEY_ID`, `DEFNEX_BACKUP_S3_SECRET_ACCESS_KEY` | Required, dedicated backup credentials |
| `DEFNEX_BACKUP_S3_SESSION_TOKEN` | Optional session token |
| `DEFNEX_BACKUP_S3_REGION` | Defaults to `us-east-1` |
| `DEFNEX_BACKUP_S3_PREFIX` | Defaults to `defnex/backups`. Use a unique prefix per installation |
| `DEFNEX_BACKUP_S3_ENDPOINT` | Custom HTTPS origin such as `https://minio.internal.example:9000`. Omit for AWS |
| `DEFNEX_BACKUP_S3_PATH_STYLE` | Defaults to true for a custom origin and false for AWS |
| `DEFNEX_BACKUP_S3_CA_FILE` | Optional PEM file for a private S3 CA |

## Run and verify

```sh
defnex metadata backup run
defnex metadata backup verify --id "$BACKUP_ID"
```

Save the returned JSON receipt in a protected location outside the source database and bucket. Set `BACKUP_ID` to its 64-character `id`. The receipt also contains `started_at`, `schema_version`, compressed `bytes`, number of `parts` and the dump's `sha256`. Treat the ID as a trusted reference. An attacker with write access to storage could add a different backup and a matching manifest. Never restore an untrusted dump.

DefneX checks that `pg_restore` can decode the dump, uploads independent 8 MiB parts, and reads each part back for size and SHA-256 verification. The last part can be shorter. A successful run publishes and verifies `<prefix>/manifests/<id>.json` last. The ID is the manifest's SHA-256. The manifest lists the ordered hashes under `<prefix>/<run>/<hash>.part`. Retain all parts at least as long as their manifest. An interrupted upload can leave unreferenced parts. DefneX never deletes remote objects.

`verify` works with no source database. It checks the manifest, each part and the complete dump, then decodes the contents with [pg_restore](https://www.postgresql.org/docs/16/app-pgrestore.html). Verify a known receipt independently after deployment and perform regular isolated restore drills. Decoding alone cannot check dependencies or permissions on the recovery server.

## Schedule backups

Choose one scheduler per database. An advisory lock rejects overlapping runs. Forward successful receipts to protected storage and alert on failed jobs and overdue receipts. A process restart can create an additional recovery point.

- **Binary** — Run `defnex metadata backup watch --interval-minutes 1440` under a supervisor. It starts immediately, then sleeps for the interval after each success. The range is 1 to 10,080 minutes. It exits on failure so the supervisor can report and restart it. An existing external scheduler can call `backup run` instead.
- **Compose** — Supply the backup credentials in the protected Compose environment. Start the initialized installation with `docker compose -f compose.metadata.yaml --profile backup up -d --build`. The dedicated service defaults to 1,440 minutes. Override `DEFNEX_BACKUP_INTERVAL_MINUTES` as needed. Inspect `docker compose -f compose.metadata.yaml --profile backup logs backup`. For a private CA, mount the PEM file read-only in the backup service and set the container path.
- **Helm** — Build the separate client image with `docker build --target backup -t registry.internal/defnex-backup:0.1.0 .` and make it available to the cluster. Create a dedicated Secret with the S3 variable names above as keys. Set a separate `caSecret` containing `ca.crt` if needed. Merge the following values with a bundled or external management database. The CronJob uses UTC and forbids overlapping jobs. Adjust scratch capacity to the expected dump size.

```yaml
metadataBackup:
  enabled: true
  schedule: "0 2 * * *"
  image: registry.internal/defnex-backup:0.1.0
  existingSecret: defnex-backup-s3
  scratchSize: 10Gi
```

## Backups in the console

Migrate to schema 12 with `defnex metadata init` before starting the agent. Open **Backups** as an authenticated administrator. For delegated access grant `backup.read` to see the page, `backup.manage` for backup and verification, and `backup.restore` for recovery. The page shows the last 100 operations, compressed size, agent heartbeat, last archived WAL and connected replica count. These diagnostics alone cannot confirm recovery coverage.

Run one agent per management database. `defnex metadata backup serve` accepts interactive jobs with an external scheduler. `backup watch` also schedules immediate and periodic backups. Compose runs the latter under the backup profile. For Helm keep the CronJob and set `metadataBackup.agent.enabled=true` to add a dedicated single-replica deployment running `serve`.

To enable the restore button provision a separate, empty database. Supply the following **only to the agent**.

- `DEFNEX_RECOVERY_HOST`, `DEFNEX_RECOVERY_DATABASE`, `DEFNEX_RECOVERY_USER`, `DEFNEX_RECOVERY_PASSWORD` for the recovery database owner.
- Optional `DEFNEX_RECOVERY_PORT` (5432), `DEFNEX_RECOVERY_TLS` (true) and `DEFNEX_RECOVERY_CA_FILE` (mounted PEM path).
- On Helm use a separate `metadataBackup.agent.recoverySecret` with the four required keys and optional port above. TLS is enforced. Set `metadataBackup.agent.caSecret` for a private CA under key `ca.crt`.

Use **Verify** on a successful backup from the current destination. Confirm the displayed recovery database name exactly to request a restore. The console cannot specify a connection or upload a dump. A stale version, busy queue, missing heartbeat or mismatched receipt is rejected. Agent startup marks pending and running requests interrupted. Inspect the actual destination before retrying an interrupted restore. Keep independent receipts for disaster recovery when the management database itself is unavailable.

## Restore into an isolated database

1. Keep the recovery environment disconnected from live jobs, scheduling and data endpoints. Use a trusted receipt. This release reads backups from schemas 5 through 12. Schema 12 retains the governance policy. A logical restore discards pending rollback and reset requests. Request fresh approval after reviewing the restored state. Schema 11 includes pending deliveries and catalog contracts. Resolve any in-flight writes against the actual destination before resuming a restored job. A backup can predate a destination commit. Restore pauses pipeline schedules and expires pending or in-progress repair approvals. Review differences again before applying any repair. Review dates and job ownership before saving any schedule again. Schema baselines remain available. Resumable copy parts live in the target database and require separate protection. It preserves any [pending SIEM events](siem.md#operations-and-recovery) and pauses forwarding. Earlier versions migrate in the same restore transaction. Restore resets the agent heartbeat and pending jobs, and clears session membership and login counters. New dumps exclude the data in both security tables. Verify the backup first.
2. Create a fresh database owned by the recovery role. Set **all** `DEFNEX_METADATA_*` settings for that target, including the host, user, credentials, TLS and database. Do not run `metadata init` or start the console there. The command refuses a system database, a nonempty target or a different confirmation name. Use an ordinary name containing letters, digits, dots, underscores or hyphens.
3. Confirm the literal target name. For a new database called `defnex_restore`, run the following command after configuring the target connection.

```sh
defnex metadata backup restore --id "$BACKUP_ID" --confirm-empty-database defnex_restore
defnex metadata retention status
defnex metadata retention cleanup status
defnex metadata checkpoint --job orders
```

The restore checks the complete backup and decodes it before writing to PostgreSQL. It repeats the empty-target check under a lock, imports the SQL and disables both retention schedules in [one psql transaction](https://www.postgresql.org/docs/16/app-psql.html). Policy versions advance to invalidate old confirmations. An SQL failure rolls back the import. If the final readiness check reports an error after commit, inspect the isolated database before retrying.

Compare checkpoints, workspace versions, log samples, holds and external receipts. Reapply grants and reconnect the correct secrets. Reconcile changes since the backup, including new holds and any progress in the destination. Check source log availability and replay safety before permitting worker traffic. Keep the original writers stopped during cutover. Re-enable the schedules explicitly after review. Record recovery time and the latest recoverable checkpoint.

The [CI recovery exercise](../scripts/check-metadata-backup.py) covers scheduled and multi-part uploads, corrupted parts, wrong and populated targets, SQL rollback, restored holds, disabled schedules and checkpoint comparison.

## Rehearse loss of the management server

The [recovery drill](../scripts/check-disaster-recovery.py) writes a hold, backs up to a disposable S3-compatible bucket, confirms a later hold and removes the original PostgreSQL server. A second server verifies the receipt and restores the backup. The drill checks the checkpoint, hold and governance policy, requires empty session and approval tables and confirms a new write by reading it back.

One local run restored checkpoint 17 from 75,208 bytes. The latest recovered marker was at most 2.387 seconds old at outage. The single post-backup hold was lost as expected. The first verified write on the replacement took 5.989 seconds from outage. These measurements cover a small Docker fixture. Repeat with your off-site storage, production volume and failover procedure to set RPO and RTO. Reconcile missing holds from independent records before restarting retention or workers.
