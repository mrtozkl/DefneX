# Management PostgreSQL recovery and failover

Choose the deployment that runs your management database. The [logical backup agent](metadata-backup.md) works independently with either deployment. Each repository needs a dedicated prefix, storage credentials, encryption and retention rules. Keep pgBackRest, Barman, log exports and logical backup manifests separate. Database recovery does not roll back replicated business data or recover local secrets.

## Compose with pgBackRest

The optional [PITR overlay](../compose.pitr.yaml) runs PostgreSQL 16 with [pgBackRest](https://pgbackrest.org/user-guide.html). Use it with the PostgreSQL 16 volume from [the base deployment](metadata-deployment.md). Stop writers and take a verified backup before changing an existing database. Keep the Compose project name and data volume unchanged. Check available WAL and backup space.

Create a private environment file outside the repository. Only the PostgreSQL service and the physical backup job read it. Use the storage hostname without a scheme. For example, these are the [repository settings](https://pgbackrest.org/configuration.html) for a path-style HTTPS service.

```dotenv
PGBACKREST_REPO1_S3_BUCKET=management-dr
PGBACKREST_REPO1_PATH=/site-a/cluster-01
PGBACKREST_REPO1_S3_ENDPOINT=minio.example.internal
PGBACKREST_REPO1_STORAGE_PORT=9000
PGBACKREST_REPO1_S3_REGION=us-east-1
PGBACKREST_REPO1_S3_URI_STYLE=path
PGBACKREST_REPO1_S3_KEY=replace-with-dedicated-key
PGBACKREST_REPO1_S3_KEY_SECRET=replace-with-dedicated-secret
```

Use the regional endpoint and matching region for AWS. Omit the custom port and path style when using the standard HTTPS port and virtual-hosted requests. For private certificates mount the CA file read-only into both services and the recovery container and set `PGBACKREST_REPO1_STORAGE_CA_FILE` to its container path. Allow listing, reading, writing and expiry within the dedicated repository. Use read-only credentials for a restore drill.

With the base deployment variables supplied, start the overlay and wait for a completed full backup.

```sh
export DEFNEX_PITR_ENV_FILE=/protected/pgbackrest.env
docker compose -f compose.metadata.yaml -f compose.pitr.yaml up -d --build
docker compose -f compose.metadata.yaml -f compose.pitr.yaml logs pitr-backup
docker compose -f compose.metadata.yaml -f compose.pitr.yaml exec -u postgres metadata \
  pgbackrest --stanza=defnex info
```

Include both files on future Compose updates. Add `--profile backup` when also using the logical agent. The backup service creates the stanza, checks WAL delivery, takes an immediate full backup, then waits `DEFNEX_PITR_INTERVAL_MINUTES` minutes between successful runs (default 1440). Each restart can create a new full backup. Retention is seven full backups. Check the earliest recoverable point after restarts and verify repository expiration against storage retention rules.

PostgreSQL archives completed segments and uses `archive_timeout=60s`. The interval alone cannot guarantee a recovery point. Monitor `pg_stat_archiver`, last successful base backup, archive failures, queued WAL and free space on the primary. A failing archive command can fill the WAL volume. Restore connectivity and check delivery before resuming normal traffic. Never delete WAL manually. See [PostgreSQL continuous archiving](https://www.postgresql.org/docs/16/continuous-archiving.html).

### Recover into a separate directory

Choose a completed full backup before the target and confirm archived WAL extends past the target on that timeline. Use UTC with a `+00` suffix. Set `LABEL` and `TARGET` from the actual backup list and incident timeline. Prepare an empty directory on separate storage writable by the image's `postgres` user. Mount only the new directory. The container needs outbound access to the repository. It exposes no PostgreSQL TCP listener.

```sh
docker run -d --name defnex-recovery --user postgres \
  --mount type=bind,source=/srv/defnex-dr/new-restore,target=/recovery \
  --env-file /protected/pgbackrest-readonly.env -e PGBACKREST_REPO1_TYPE=s3 \
  --entrypoint defnex-pitr defnex-pitr:pg16 recover "$LABEL" "$TARGET"
docker logs defnex-recovery
docker exec -u postgres defnex-recovery psql -h /recovery/socket -U postgres -d defnex \
  -c "SELECT pg_is_in_recovery(), pg_get_wal_replay_pause_state(), pg_last_xact_replay_timestamp()"
```

Require `true` and `paused`. A responding socket alone is insufficient. The helper refuses an existing `/recovery/pgdata`. It leaves replay paused and archiving disabled. Inspect the data, export verified records or take a logical dump for a separately provisioned replacement. Keep the recovered instance isolated. A physical restore retains the old schedules and permissions.

## Kubernetes with CloudNativePG

Use the separate [database chart](../charts/defnex-postgres) with the CloudNativePG operator, its CRDs and the [Barman Cloud plugin](https://cloudnative-pg.io/plugin-barman-cloud/docs/usage/) installed. The template targets the CloudNativePG 1.28 API and Barman `ObjectStore` v1. Confirm compatibility with the installed versions. Provision three schedulable nodes, durable storage and a dedicated Secret `metadata-wal` containing `ACCESS_KEY_ID` and `SECRET_ACCESS_KEY` in the release namespace. Select a unique prefix. The optional `archive.endpoint` accepts an HTTPS origin, and `archive.caSecret` uses key `ca.crt`.

```sh
helm install defnex-db charts/defnex-postgres \
  --set archive.destination=s3://management-dr/site-b/ \
  --set archive.existingSecret=metadata-wal
kubectl get clusters.postgresql.cnpg.io,backups.postgresql.cnpg.io
kubectl get service defnex-db-rw
```

Verify three ready instances, a successful initial base backup and continuous archival before connecting the application. The default six-field schedule runs daily at 02:00. Configure the retention window and verify cleanup in your object store. The chart keeps Cluster and ObjectStore resources when the release is removed.

Merge the following into the existing authenticated DefneX Helm values. Keep both releases in the same namespace. The application reads the generated application password and public CA certificate. It follows the operator's writable service.

```yaml
metadataPostgres:
  mode: external
  existingSecret: defnex-db-app
  external:
    host: defnex-db-rw
    passwordKey: password
    database: defnex
    user: defnex
    tls: true
    caSecret: defnex-db-ca
```

The cluster requires one synchronous replica for writes and uses required pod anti-affinity. Missing synchronous standbys can block commits. The operator controls promotion with a 10-second failover delay. Its [failover quorum feature](https://cloudnative-pg.io/docs/1.28/failover/) is experimental. Validate the feature in staging before production. During a controlled primary outage check that the old primary cannot write, the service selects one new primary, the last acknowledged marker survives and new synchronous writes succeed. Existing sessions and advisory locks need to be re-established. Verify worker ownership and checkpoint reconciliation before restarting jobs.

For a [time recovery](https://cloudnative-pg.io/docs/1.28/recovery/) install a **new release**. Supply the original prefix and server name with a read-only Secret. Repeat the original endpoint and CA settings as appropriate.

```sh
helm install defnex-dr charts/defnex-postgres \
  --set archive.destination=s3://management-dr/site-b/ \
  --set archive.existingSecret=metadata-wal-reader \
  --set recovery.source=defnex-db --set-string "recovery.targetTime=$TARGET"
```

The recovery template omits the scheduled backup and WAL writer for the source repository. The recovered cluster may become writable. Restrict access, review timers, and provision a new backup destination before any cutover. Keep the original installation fenced until the replacement is verified.

## Drill acceptance

Record the time of the simulated failure, the newest recovered committed marker, first readable data and first successful application write. Use these to measure actual data loss and service restoration time. Check job positions against source slots and destination data, confirm audit history and retention holds, and resolve any later changes before re-enabling writers. Preserve the original database and independent recovery evidence.

### Losing a database and worker together

Use a disposable Kubernetes cluster with three worker nodes, one PostgreSQL 16 instance on each and one required synchronous replica. Keep the operator, source, target and standby off the node hosting the management primary. Use the management writer Service for all workers.

1. Start a managed PostgreSQL pipeline with target fencing and transaction receipts. In **Workers**, record the active run. Wait for the first committed row and checkpoint, then start the [standby](metadata-operations.md). Verify that both replicas are streaming and that a known marker commits in management PostgreSQL.
2. Stop the disposable node hosting both the active worker and the primary. Record the time. Insert a second source row while that node remains offline.
3. Check that CloudNativePG elects a new primary and the writer Service has exactly one ready endpoint. Confirm the old node is isolated. Read the marker and check that the checkpoint has not regressed on the new primary, then commit a fresh marker with the remaining synchronous replica.
4. In **Workers**, confirm the previous run was interrupted and the new run points back to it. Verify a newer target epoch, the second checkpoint and one application of each row. A unique audit table populated by an insert and update trigger can detect replay that an upsert would hide.
5. Record whether the standby Pod restarted or needed intervention. Test a planned stop during reconnection separately. A stop must leave the job without a replacement writer.

In a local four-node kind drill with CloudNativePG 1.28.4, the 0.1.0 standby exited and needed to be re-armed. With the reconnect change, the new writer endpoint was observed after 66 seconds and delivery was verified by 75 seconds. The standby Pod had zero restarts. Both rows triggered exactly one write and the target epoch advanced. A stop during a separate disconnect prevented takeover.

These observations cover a single Docker host. Test independent failure domains, storage fencing, network partitions and the production CA separately.

[The PITR fixture](../scripts/check-pitr.py) verifies a local repository and, with `--s3`, a private TLS SeaweedFS endpoint. [The PostgreSQL failover fixture](../scripts/check-postgres-ha.py) uses three processes with scripted promotion. [The chart check](../scripts/check-postgres-chart.py) validates rendered resources. Operator election, storage-provider behavior and end-to-end service recovery need a staging drill on the intended infrastructure.
